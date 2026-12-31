namespace PicoActor;

/// <summary>
/// Default IActorSystem implementation. Manages actor lifecycle:
/// creation, retrieval, message routing, and stopping.
/// Registered as a PicoDI Singleton.
/// </summary>
public sealed class ActorSystem : IActorSystem, IActorPassivationHost
{
    private readonly ConcurrentDictionary<Guid, ActorBase> _registry = new();
    private readonly ConcurrentDictionary<Type, Func<ICommand, object>> _factories = new();
    private readonly ConcurrentDictionary<Type, Func<object>> _rebuildFactories = new();

    /// <summary>
    /// One unwired probe per event-sourced actor type for <see cref="IsTerminalEvent(Type, IEvent)"/>
    /// — constructed once from the registered rebuild factory, marked discarded and stopped so
    /// its loop never runs a lifecycle hook or dispatches a command. The terminal predicate is
    /// pure, so sharing the instance across callers is safe.
    /// </summary>
    private readonly ConcurrentDictionary<Type, EventSourcedActor> _terminalProbes = new();

    /// <summary>
    /// Per-id single-flight gates for <see cref="GetAsync{T}"/> (rebuild + initialization).
    /// Entries are never reclaimed — see the gate comment in <see cref="GetAsync{T}"/>.
    /// </summary>
    private readonly RebuildGateTable _rebuildGates = new();

    /// <summary>Number of per-id rebuild gates currently tracked (diagnostic/test hook).</summary>
    internal int RebuildGateCount => _rebuildGates.Count;

    /// <summary>
    /// Number of <see cref="StopAllAsync"/> calls currently running: while it is above zero,
    /// new work is refused and lookups miss. A counter, not a flag — concurrent mass stops
    /// overlap, and the window must stay open until the LAST one returns (the first returning
    /// call used to close it while another shutdown was still stopping actors).
    /// </summary>
    private int _stopping;

    private readonly IEventStore _eventStore;
    private readonly IDomainEventPublisher? _publisher;
    private readonly ILogger? _logger;

    /// <summary>
    /// Per-actor bound on waiting for a loop to exit (<see langword="null"/> = unbounded,
    /// the default). Keeps a handler that ignores its stop token from hanging shutdown.
    /// </summary>
    private readonly TimeSpan? _stopTimeout;

    /// <summary>Idle budget for passivation; <see langword="null"/> = disabled (the default).</summary>
    private readonly TimeSpan? _idleTimeout;

    /// <summary>Cadence of the background sweeper (only meaningful with <see cref="_idleTimeout"/>).</summary>
    private readonly TimeSpan _idleSweepInterval;

    /// <summary>Owns the sweeper loop's lifetime; cancelled and awaited by <see cref="StopAllAsync"/>.</summary>
    private readonly CancellationTokenSource? _idleSweepCts;

    /// <summary>The background sweeper (null when passivation is disabled).</summary>
    private readonly Task? _idleSweepLoop;

    private long _passivatedCount;
    private long _reactivatedCount;

    /// <summary>
    /// Floor for the DERIVED sweep interval (<see cref="ActorSystemOptions.IdleSweepInterval"/>
    /// unset). An explicitly configured interval is honoured as-is: only the default has to be
    /// protected from a pathological timeout (a 1ms budget would otherwise sweep in a busy loop).
    /// </summary>
    private static readonly TimeSpan MinIdleSweepInterval = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Opt-in snapshot threshold per actor (<see langword="null"/> = off, the default), handed
    /// to every ES actor through <see cref="WireActor"/>.
    /// </summary>
    private readonly int? _snapshotEveryNEvents;

    /// <summary>
    /// Creates an ActorSystem from <paramref name="options"/>. This is the single
    /// construction path — the event store must be chosen explicitly via
    /// <see cref="ActorSystemOptions.EventStore"/>.
    /// </summary>
    public ActorSystem(ActorSystemOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _eventStore = options.EventStore;
        _publisher = options.DomainEventPublisher;
        _logger = options.Logger;
        _stopTimeout = options.StopTimeout;
        _snapshotEveryNEvents = options.SnapshotEveryNEvents;

        // Passivation is opt-in. Reject a meaningless budget at construction instead of sweeping
        // with it: "disabled" is null, and zero/negative would silently mean "sweep everything
        // immediately" — the opposite of an idle budget.
        if (options.IdleTimeout is { } configuredTimeout && configuredTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                nameof(options),
                configuredTimeout,
                "ActorSystemOptions.IdleTimeout must be positive; use null to disable idle passivation."
            );

        if (
            options.IdleSweepInterval is { } configuredInterval
            && configuredInterval <= TimeSpan.Zero
        )
            throw new ArgumentOutOfRangeException(
                nameof(options),
                configuredInterval,
                "ActorSystemOptions.IdleSweepInterval must be positive."
            );

        if (options.IdleTimeout is { } idleTimeout)
        {
            _idleTimeout = idleTimeout;

            // Derived default: half the idle budget, floored at one second (a 1ms budget would
            // otherwise sweep in a busy loop). For budgets of 2s and up an actor is therefore
            // reclaimed within roughly 1.5x its budget; below 2s the one-second floor dominates,
            // and a reclaim takes up to (budget + 1s).
            var derived = idleTimeout / 2;
            _idleSweepInterval =
                options.IdleSweepInterval
                ?? (derived < MinIdleSweepInterval ? MinIdleSweepInterval : derived);

            _idleSweepCts = new CancellationTokenSource();
            _idleSweepLoop = SweepIdleActorsLoopAsync(_idleSweepCts.Token);
        }
    }

    // ═══════════════════════════════════════════════════════════
    // Registration
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public void Register<T>(Func<ICommand, T> createFactory, Func<T>? rebuildFactory = null)
        where T : IActor
    {
        ArgumentNullException.ThrowIfNull(createFactory);

        // Composition-root validation: the runtime owns the mailbox/lifecycle and only
        // wires event-store persistence for Actor / EventSourcedActor. Reject shapes it
        // cannot serve BEFORE anything is built — otherwise a hand-rolled IEventSourcedActor
        // would silently never persist, and a non-Actor implementation would fail later
        // with a bare InvalidCastException that hides the real contract.
        if (!typeof(ActorBase).IsAssignableFrom(typeof(T)))
            throw new InvalidOperationException(
                $"{typeof(T).Name} implements IActor but does not derive from Actor; "
                    + "actor types must derive from Actor (the runtime owns the mailbox and lifecycle)."
            );

        if (
            typeof(IEventSourcedActor).IsAssignableFrom(typeof(T))
            && !typeof(EventSourcedActor).IsAssignableFrom(typeof(T))
        )
            throw new InvalidOperationException(
                $"{typeof(T).Name} implements IEventSourcedActor but does not derive from "
                    + "EventSourcedActor; the runtime only wires event-store persistence for "
                    + "EventSourcedActor — a hand-rolled implementation would silently never persist."
            );

        // TryAdd, not assignment: a duplicate registration is a startup bug, and silently
        // replacing the first factory would hide it. Atomic — concurrent Register calls
        // for the same type cannot both win.
        if (!_factories.TryAdd(typeof(T), cmd => createFactory(cmd)!))
            throw new InvalidOperationException(
                $"{typeof(T).Name} is already registered. Register each actor type exactly once."
            );

        if (rebuildFactory is not null)
            _rebuildFactories[typeof(T)] = () => rebuildFactory()!;
    }

    // ═══════════════════════════════════════════════════════════
    // Creation
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public async ValueTask<T> CreateAsync<T>(ICommand command)
        where T : IActor
    {
        // Refuse new actors while the system is shutting down: one registered after the
        // mass stop's snapshot would outlive the shutdown (and be handed to a caller that
        // is about to be disposed). Checked before anything is constructed.
        if (Volatile.Read(ref _stopping) > 0)
            throw new InvalidOperationException("Actor system is stopping.");

        var id = Guid.CreateVersion7();
        if (!_factories.TryGetValue(typeof(T), out var factory))
            throw new InvalidOperationException(
                $"No factory registered for {typeof(T).Name}. Call Register<T> first."
            );

        // 1. Call factory with creation command → constructor processes atomically
        var actor = (ActorBase)factory(command);

        // 2. Wire into the system: framework-generated UUID v7 identity (actor ids
        //    are framework-owned), system reference, error routing, ES plumbing
        WireActor(actor, id);

        // 3. Register in the system — a conflict means a duplicate-id bug; fail loudly.
        //    Discard: the creation constructor already staged events (RaiseEvent
        //    in Actor(ICommand)) that flush in the loop's OnReadyAsync. Without
        //    clearing them, the discarded actor's init flush would race the
        //    winner's flush on the same stream — surfacing ConcurrencyException
        //    here instead of the documented InvalidOperationException, or (given
        //    the store's check-then-act gap) silently appending duplicate events.
        if (!_registry.TryAdd(id, actor))
        {
            if (actor is IEventSourcedActor eventSourced)
                eventSourced.CommitEvents();
            await actor.StopAsync().ConfigureAwait(false);
            throw new InvalidOperationException($"Actor {id} already exists.");
        }

        // 4. Release the consumption loop gate and wait for initialization
        //    (OnReadyAsync: persist + mutate).
        //    If persistence fails, remove from registry and propagate exception.
        await CompleteInitializationAsync(actor, id);

        // Initialization can finish AFTER the actor was taken out of the system (a
        // concurrent StopAsync/RequestStop, or the actor removing itself). Its init still
        // succeeds, so returning it would hand the caller a live-looking handle to a dead
        // actor - fail loudly and clean the loop up instead.
        if (!_registry.TryGetValue(id, out var registered) || !ReferenceEquals(registered, actor))
        {
            try
            {
                await actor.StopAsync().ConfigureAwait(false);
            }
            catch
            {
                // Cleanup only: the documented exception must be the one the caller sees.
            }

            // Terminal at creation: the creation command itself raised the stream's terminal event,
            // so the actor auto-stopped and left the registry BY DESIGN. Its Id is the useful handle
            // (the same rule ResolveAfterInitialization uses for a saga that completed during a
            // lookup) — the caller learns the stream is over, not that creation failed.
            if (actor is EventSourcedActor { IsTerminal: true } terminalCreated)
                return (T)(IActor)terminalCreated;

            throw new InvalidOperationException(
                $"Actor {id} was stopped during initialization; it is not registered."
            );
        }

        // Best effort: the actor is created and registered at this point, so a throwing
        // sink must not turn a SUCCESSFUL creation into an exception (the caller would get
        // no handle while the registry keeps the actor). Same shape as StopAsync.
        TryLog(l => l.Info($"Actor {typeof(T).Name} created: {id}"));

        return (T)(IActor)actor;
    }

    // ═══════════════════════════════════════════════════════════
    // Retrieval
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public async ValueTask<T?> GetAsync<T>(Guid id)
        where T : IActor
    {
        // A lookup during shutdown must not resurrect or hand out an actor that the mass
        // stop is about to terminate (or has just terminated).
        if (Volatile.Read(ref _stopping) > 0)
            return default;

        if (_registry.TryGetValue(id, out var existing))
            return await ResolveRegisteredAsync<T>(id, existing).ConfigureAwait(false);

        if (!_rebuildFactories.TryGetValue(typeof(T), out var rebuildFactory))
            return default;

        if (!typeof(IEventSourcedActor).IsAssignableFrom(typeof(T)))
            return default;

        // Single-flight per id: callers that miss the registry must not each build and
        // initialize their own copy of the same aggregate. A duplicate copy replays the
        // stream twice and, for a saga, resumes twice - so the second resume flushes on
        // top of the first and dies with ConcurrencyException. The gate is held THROUGH
        // initialization: that is what makes the re-check below meaningful (a registered
        // but still initializing instance must not be handed out).
        //
        // The stream is read ONCE, under the gate. There is no prefetch to reuse: one taken
        // outside the gate could already be stale by the time the gate is acquired, and
        // replaying it would resume a saga that has already completed (a previous caller's
        // rebuild leaves nothing registered for a terminal saga, a stopped copy or a failed
        // init; the shutdown side removes the registry entry BEFORE its draining loop flushes
        // the terminal event, which is invisible to the registry). Reading once under the gate
        // makes "the replayed baseline cannot predate the gate" structural instead of a rule
        // to remember.
        var gate = _rebuildGates.Acquire(id);
        await gate.Semaphore.WaitAsync().ConfigureAwait(false);
        _rebuildGates.Entered(id);
        try
        {
            // Another caller may have completed the rebuild while we waited.
            if (_registry.TryGetValue(id, out var winner))
                return await ResolveRegisteredAsync<T>(id, winner).ConfigureAwait(false);

            // An ARCHIVED stream is not resurrected either — the same refusal as an already-terminal
            // stream, answered BEFORE any read: the store's LoadAsync contract is unchanged (an
            // archived stream loads as empty), so a store that still exposes the id would otherwise
            // rebuild from nothing. Asked under the per-id rebuild gate, beside the read it guards.
            if (
                _eventStore is IArchivedStreamStore archivedStore
                && await archivedStore.IsArchivedAsync(id).ConfigureAwait(false)
            )
                return default;

            // Capability discovery is this ONE test: a store that implements the cursor read
            // port is rebuilt through it (the tail is read and materialized, the head is never
            // turned into domain events), every other store keeps the LoadAsync path. No option
            // slot, no wrapper: the store instance itself decides.
            if (_eventStore is IEventLogReader reader)
                return await RebuildFromReaderAsync<T>(reader, id, rebuildFactory)
                    .ConfigureAwait(false);

            // A COMPACTED store that is not a cursor reader is rebuilt from ONE consistent slice
            // observation (BaseVersion, hot events, EndVersion): the snapshot restore is guarded
            // against the ABSOLUTE EndVersion, the tail window starts at (snapshot.Version - Base),
            // and a snapshot older than the base escapes to the full logical history.
            if (_eventStore is ICompactedEventStore compactedStore)
            {
                var slice = await compactedStore.LoadSliceAsync(id).ConfigureAwait(false);
                if (slice is null || (slice.EndVersion == 0 && slice.Events.Count == 0))
                    return default;

                var compactedActor = (ActorBase)(IActor)rebuildFactory();
                WireActor(compactedActor, id);
                bool compactedCoversStream;
                try
                {
                    compactedCoversStream = await RestoreOrReplaySliceAsync(compactedActor, slice)
                        .ConfigureAwait(false);
                }
                catch
                {
                    await DiscardDuplicateAsync(compactedActor);
                    throw;
                }

                return await FinishRebuildAsync<T>(compactedActor, id, compactedCoversStream)
                    .ConfigureAwait(false);
            }

            var events = await _eventStore.LoadAsync(id).ConfigureAwait(false);
            if (events.Count == 0)
                return default;

            var actor = (ActorBase)(IActor)rebuildFactory();
            WireActor(actor, id);

            // Full-path resource cleanup: any failure point after the rebuild (replay/init)
            // marks the actor discarded + StopAsync + rethrow.
            // The actor is already constructed (_loopTask started, gate not released) —
            // without cleanup it leaks; without the discarded marker, StopAsync releasing
            // the gate would let partially replayed state run OnReadyAsync (including saga resume).
            bool snapshotCoversStream;
            try
            {
                // Snapshot-accelerated when the store and the aggregate both support it;
                // the full replay is the fallback, never a worse path before.
                snapshotCoversStream = await RestoreOrReplayAsync(actor, events)
                    .ConfigureAwait(false);
            }
            catch
            {
                await DiscardDuplicateAsync(actor);
                throw;
            }

            return await FinishRebuildAsync<T>(actor, id, snapshotCoversStream)
                .ConfigureAwait(false);
        }
        finally
        {
            // Release BEFORE marking the gate idle: an idle gate may be evicted (and its
            // semaphore disposed) by the table, and it must not be disposed while we still
            // have to call Release on it.
            gate.Semaphore.Release();
            _rebuildGates.Exited(id);
        }
    }

    /// <summary>
    /// The registry/initialization tail of a rebuild, SHARED by the cursor path and the
    /// <c>LoadAsync</c> fallback so the two can never drift: terminal-saga refusal, ownership
    /// registration with the duplicate-discard branch, initialization, the
    /// "rebuilt from events" log, passivation bookkeeping and the final registry resolve.
    /// <para>
    /// The per-id rebuild gate is NOT touched here — it stays owned by
    /// <see cref="GetAsync{T}"/>'s <c>finally</c>, which is what keeps "one rebuild per id at a
    /// time" true for both paths.
    /// </para>
    /// </summary>
    private async ValueTask<T?> FinishRebuildAsync<T>(
        ActorBase actor,
        Guid id,
        bool snapshotCoversStream = false
    )
        where T : IActor
    {
        var es = (IEventSourcedActor)actor;

        // A stream that is already TERMINAL must not be resurrected — the terminal event is the LAST
        // event of its stream (ITerminalEvent / EventSourcedActor.IsTerminalEvent; a saga's own
        // Completed/Failed is the same judgement). Two ways the terminal is known:
        //   · replay-derived: the terminal event was applied during the replay (IsTerminal);
        //   · snapshot-derived: a snapshot restored PAST the terminal event and the replay saw no
        //     event at all after it — the one case the replay cannot decide. Then the stream's LAST
        //     event decides, read through IEventLogTailReader (one event, from the end of the file):
        //     the same authority a sweep trusts.
        if (
            actor is EventSourcedActor terminal
            && (
                terminal.IsTerminal
                || (
                    snapshotCoversStream
                    && await TailSaysTerminalAsync(terminal, id).ConfigureAwait(false)
                )
            )
        )
        {
            await actor.StopAsync().ConfigureAwait(false);
            return default;
        }

        // DEFENSIVE, and unreachable in a correct process: the per-id gate above is held
        // through registration, so no second rebuild of this id can be racing this
        // TryAdd — every concurrent caller either waited on the gate (and found this
        // instance as a registry hit) or is behind us. The branch is kept because the
        // registry is only private by accident of assembly boundaries, not by contract:
        // if anything ever adds an entry for this id out of band, the loser must still be
        // discarded (no second copy resuming/flushing) instead of silently overwriting
        // the owner.
        if (!_registry.TryAdd(id, actor))
        {
            TryLog(l =>
                l.Warning(
                    $"Actor {typeof(T).Name} {id} already rebuilt by another thread, discarding duplicate"
                )
            );
            await DiscardDuplicateAsync(actor);

            if (_registry.TryGetValue(id, out var owner))
            {
                // Same type guard as the registry-hit path above: if another thread won
                // the rebuild with a DIFFERENT aggregate type, degrade to default instead
                // of throwing InvalidCastException from the cast.
                return owner is T typedOwner ? typedOwner : default;
            }

            return default;
        }

        // Release the consumption loop gate and wait for initialization
        // (OnReadyAsync: persist + mutate). The helper removes the actor from the
        // registry and stops it on failure, then rethrows the original exception.
        await CompleteInitializationAsync(actor, id);

        // Init can end with the instance no longer registered: a terminal saga removes
        // itself, and a concurrent stop can take it out. Resolve against the CURRENT
        // registry state instead of returning a dead handle.
        // Best effort: the rebuild succeeded, so a broken sink must not fail the lookup.
        TryLog(l => l.Info($"Actor {typeof(T).Name} rebuilt from events: {id} (v{es.Version})"));

        // Passivation bookkeeping: a reclaim is only paid off here (see PassivatedCount).
        NoteReactivated();

        return ResolveAfterInitialization<T>(id, actor);
    }

    /// <summary>
    /// Rebuild through the store's cursor read port: open ONCE at the snapshot's tail, take the
    /// stream length from THAT ONE observation and materialize only the events the snapshot does
    /// not already cover.
    /// <para>
    /// TWO openings, one observation each. A store that can seek
    /// (<see cref="IEventLogOffsetReader"/>) is opened at the byte offset the snapshot recorded, and
    /// the length is derived from the events that read produced; every other store — and every snapshot
    /// without a usable offset — is opened at <c>snapshot.Version + 1</c> and the length is the
    /// <see cref="IEventCursor.End"/> the store's scan reported. Both converge on the same replay.
    /// </para>
    /// <para>
    /// The single observation is the point: the rollback guard, the "did the tail arrive" check
    /// and the reconstructed <c>Version</c> all come from ONE <see cref="IEventCursor.End"/>, so a
    /// rebuild can never mix two different views of the stream (which a second <c>LoadAsync</c>
    /// would reintroduce). Empty streams never call <paramref name="rebuildFactory"/> — not on the
    /// first open and not on the full-replay re-open.
    /// </para>
    /// <para>
    /// Nothing here throws for a rolled back or shrinking stream: an open past the end is legal,
    /// and a short drain is a mismatch that degrades to the full replay on the SAME instance.
    /// </para>
    /// <para>
    /// Snapshots are acceleration only on this path too: an UNREADABLE snapshot costs a warning
    /// and a full replay, never a failed rebuild — the same degradation contract the
    /// <c>LoadAsync</c> path gives. And <c>ulong.MaxValue</c> has no successor version, so the
    /// open position is CLAMPED instead of wrapping to 0 (which the store rejects as an
    /// out-of-range version); the rollback guard then takes over and the stream is replayed.
    /// </para>
    /// <para>
    /// The cursor never outlives the read: it is released inside its own scope, BEFORE anything is
    /// constructed and before the full-replay re-open — a cursor still held across the second open
    /// would queue behind it on the store's per-actor gate.
    /// </para>
    /// </summary>
    private async ValueTask<T?> RebuildFromReaderAsync<T>(
        IEventLogReader reader,
        Guid id,
        Func<object> rebuildFactory
    )
        where T : IActor
    {
        // The snapshot decides the OPEN POSITION only (v + 1). It never decides the guard: that
        // is compared against the End of the one open below.
        //
        // Reading the snapshot is part of the degradation contract, not an escape from it: an
        // unreadable snapshot leaves v at 0, i.e. the whole stream is replayed. It must never
        // fail the rebuild — the event stream is complete and authoritative.
        ActorSnapshot? snapshot = null;
        if (_eventStore is IEventStoreSnapshot snapshotStore)
        {
            try
            {
                snapshot = await snapshotStore.LoadSnapshotAsync(id).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                TryLog(l =>
                    l.Warning(
                        $"Actor {typeof(T).Name} {id}: snapshot ignored, replaying the full stream "
                            + $"({ex.Message})"
                    )
                );
            }
        }

        var v = snapshot?.Version ?? 0;

        // v + 1 does not exist for ulong.MaxValue (it wraps to 0, and version 0 is not a legal
        // open position): clamp to MaxValue. That open is past the end of any real stream, so the
        // rollback guard below takes over and the stream is replayed in full — degrading instead
        // of throwing ArgumentOutOfRangeException out of a recovery path.
        var openAt =
            v == 0 ? 1UL
            : v == ulong.MaxValue ? ulong.MaxValue
            : v + 1UL;

        List<IEvent> tail;
        ulong end;

        // Did the stream length come from a SCAN of the whole file (the version open) or from the tail
        // read itself (the offset open)? The distinction decides the mismatch guard below, so it is a
        // named fact rather than a comment.
        var endFromScan = false;

        // THE FAST PATH (D4): a snapshot may carry the byte position its tail starts at, and a store
        // that can seek is asked to open THERE — no line numbering, no second pass. The snapshot alone
        // does not decide: the store verifies the position against the stream file before believing it
        // (I2 — line-boundary geometry, the covered length AND the witness of the bytes the snapshot was
        // taken over) and answers "no cursor" when it cannot, which drops us onto the scan path below,
        // so an offset costs speed and never correctness. `v < ulong.MaxValue` keeps the clamp below
        // meaningful: there is no version after the maximum one.
        IEventCursor? atOffset = null;
        if (
            snapshot is { Version: > 0, StreamOffset: > 0, StreamLength: > 0 } calibrated
            && v < ulong.MaxValue
            && reader is IEventLogOffsetReader offsetReader
        )
        {
            atOffset = await offsetReader
                .OpenAtOffsetAsync(id, calibrated.StreamOffset, openAt)
                .ConfigureAwait(false);
        }

        if (atOffset is not null)
        {
            // The cursor lives in THIS scope only: released before anything is constructed, and
            // before the full-replay re-open of the same stream.
            await using (atOffset)
            {
                tail = await DrainAsync(atOffset).ConfigureAwait(false);
            }

            // I4, ONE observation: the offset open numbers nothing ahead of its position, so the stream
            // length is not something this path can look up — it is DERIVED from what the read produced.
            // The rebuilt version is therefore snapshot.Version + the events that were really there,
            // which is exactly what a scan would have concluded for the same file, and it can never mix
            // two views of the stream. A torn tail at EOF is reported by the cursor, exactly as the scan
            // path reports it, and is not one of these events.
            end = v + (ulong)tail.Count;
        }
        else
        {
            await using (var cursor = await reader.OpenAsync(id, openAt).ConfigureAwait(false))
            {
                end = cursor.End;

                // Nothing to rebuild FROM: no factory call, no initialization, not even a Version-0
                // actor.
                if (end == 0)
                    return default;

                tail = await DrainAsync(cursor).ConfigureAwait(false);
                endFromScan = true;
            }
        }

        // Rollback (a snapshot newer than the stream) and shrink (the drain delivered less than
        // End) are MISMATCHES, not exceptions: discard the snapshot, replay from version 1.
        // The `v > end` clause is defensive, subsumed by the count check; kept for readability.
        //
        // The guard is the SCAN path's, and only its: it compares the snapshot against a length taken by
        // a DIFFERENT pass than the drain. On the offset path `end` was derived from that very drain, so
        // the comparison is true by construction — a tautology is not a check, and pretending otherwise
        // would hide that the offset path's rollback protection is the store's verification (I2/I3):
        // geometry AND the covered-prefix witness, which is the only thing that refuses a stream
        // REWRITTEN in place under the snapshot — and that refusal is what sends such a stream down THIS
        // scan path in the first place.
        if (endFromScan && (v > end || v + (ulong)tail.Count != end))
            return await FullReplayAsync<T>(reader, id, rebuildFactory).ConfigureAwait(false);

        var actor = (ActorBase)(IActor)rebuildFactory();
        WireActor(actor, id);

        var es = (IEventSourcedActor)actor;
        Exception? failure = null;
        var snapshotUsed = false;

        // Same cleanup contract as the LoadAsync path: any failure after the actor exists
        // discards it (MarkDiscarded + StopAsync) before the exception reaches the caller.
        try
        {
            if (v == 0)
            {
                // No snapshot: the tail IS the whole stream.
                es.ReplayEvents(tail);
            }
            else if (
                es is ISnapshotableActor snap
                && TryApplySnapshot(snap, snapshot, end, out failure)
            )
            {
                snapshotUsed = true;
                snap.ReplayEventsFrom(v, tail);
                TryLog(l =>
                    l.Info(
                        $"Actor {typeof(T).Name} {id} restored from snapshot v{v}, "
                            + $"replayed {tail.Count} of {end} events"
                    )
                );
            }
            else if (_eventStore is ICompactedEventStore compacted)
            {
                // On a compaction store a missing/rejected/older-than-base snapshot is the escape
                // door: the FULL logical history (retained segments + hot slice). A retention gap
                // throws InvalidOperationException out of LoadFullHistoryAsync — never a partial state.
                var full = await compacted.LoadFullHistoryAsync(id).ConfigureAwait(false);
                if (full is null || full.Events.Count == 0)
                {
                    await DiscardDuplicateAsync(actor).ConfigureAwait(false);
                    return default;
                }

                RequireFullHistoryInvariant(id, full);
                es.ReplayEvents(full.Events);
                TryLog(l =>
                    l.Warning(
                        $"Actor {typeof(T).Name} {id}: snapshot ignored, replaying the full history "
                            + $"({failure?.Message ?? "actor cannot restore a snapshot"})"
                    )
                );
            }
            else
            {
                // Snapshot rejected (schema, format, throw) or the aggregate cannot restore one:
                // replay the WHOLE stream on THIS instance — never build a second actor. The tail
                // cursor is already released (its scope ended above), so this second open cannot
                // queue behind it.
                var all = await DrainAllAsync(reader, id).ConfigureAwait(false);
                if (all.Count == 0)
                {
                    // Defensive/unreachable: end > 0 was observed above, so only a stream that
                    // vanished between the two opens lands here (FullReplayAsync has the
                    // equivalent guard for the other caller).
                    await DiscardDuplicateAsync(actor).ConfigureAwait(false);
                    return default;
                }

                es.ReplayEvents(all);
                TryLog(l =>
                    l.Warning(
                        $"Actor {typeof(T).Name} {id}: snapshot ignored, replaying the full stream "
                            + $"({failure?.Message ?? "actor cannot restore a snapshot"})"
                    )
                );
            }
        }
        catch
        {
            await DiscardDuplicateAsync(actor).ConfigureAwait(false);
            throw;
        }

        // The tail check above is only paid when the snapshot covered the WHOLE stream (no event was
        // replayed after it): with a replayed tail the last event was applied and IsTerminal already
        // answers.
        return await FinishRebuildAsync<T>(actor, id, snapshotUsed && tail.Count == 0)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// The cursor path's full replay: a SECOND open at version 1, drained BEFORE anything is
    /// constructed — so a stream that vanished since the first open returns <c>default</c>
    /// instead of resurrecting an empty aggregate.
    /// </summary>
    private async ValueTask<T?> FullReplayAsync<T>(
        IEventLogReader reader,
        Guid id,
        Func<object> rebuildFactory
    )
        where T : IActor
    {
        IReadOnlyList<IEvent> all;
        if (_eventStore is ICompactedEventStore compacted)
        {
            // The escape door on a compaction store is the full logical history in ONE consistent
            // observation. A retention gap throws InvalidOperationException (logged, then propagated:
            // the caller must see the failure, never a missing/partial aggregate).
            EventStreamSlice? slice;
            try
            {
                slice = await compacted.LoadFullHistoryAsync(id).ConfigureAwait(false);
            }
            catch (InvalidOperationException ex)
            {
                TryLog(l =>
                    l.Warning(
                        $"Actor {typeof(T).Name} {id}: full-history replay failed ({ex.Message})"
                    )
                );
                throw;
            }

            if (slice is null || slice.Events.Count == 0)
                return default;

            RequireFullHistoryInvariant(id, slice);
            all = slice.Events;
        }
        else
        {
            all = await DrainAllAsync(reader, id).ConfigureAwait(false);
            if (all.Count == 0)
                return default;
        }

        var actor = (ActorBase)(IActor)rebuildFactory();
        WireActor(actor, id);

        try
        {
            ((IEventSourcedActor)actor).ReplayEvents(all);
        }
        catch
        {
            await DiscardDuplicateAsync(actor).ConfigureAwait(false);
            throw;
        }

        return await FinishRebuildAsync<T>(actor, id).ConfigureAwait(false);
    }

    /// <summary>
    /// Materialize what the cursor still holds. The runtime replays from an
    /// <see cref="IReadOnlyList{T}"/> (the actor contract is unchanged), so the TAIL is
    /// materialized here — the point of the cursor is that the head never becomes domain events.
    /// </summary>
    private static async ValueTask<List<IEvent>> DrainAsync(IEventCursor cursor)
    {
        var events = new List<IEvent>();
        while (await cursor.MoveNextAsync().ConfigureAwait(false))
            events.Add(cursor.Current);
        return events;
    }

    /// <summary>
    /// Drain a fresh cursor opened at version 1 — the whole stream as this store sees it, read
    /// from a SECOND open (never from the tail cursor that already reported its End).
    /// </summary>
    private async ValueTask<List<IEvent>> DrainAllAsync(IEventLogReader reader, Guid id)
    {
        await using var cursor = await reader.OpenAsync(id, 1).ConfigureAwait(false);
        return await DrainAsync(cursor).ConfigureAwait(false);
    }

    /// <summary>
    /// The first deserializable event of a stream, for recovery enumeration: the reader's view
    /// when the store is one, else the store's own member (the fallback for stores that did not
    /// implement the read port yet).
    /// </summary>
    private ValueTask<IEvent?> PeekFirstAsync(Guid id) =>
        _eventStore is IEventLogReader reader
            ? reader.PeekFirstAsync(id)
            : _eventStore.PeekFirstAsync(id);

    /// <summary>
    /// Decode <paramref name="snapshot"/> into <paramref name="snapshotable"/> when it describes
    /// state this stream really has: a missing snapshot, version 0 ("describes nothing") and a
    /// version past the stream end (a rolled back or truncated stream) are all "no". A throwing
    /// restore is a "no" too, with the exception reported through
    /// <paramref name="failure"/> — snapshots are acceleration only, so this never throws.
    /// <para>
    /// Both rebuild paths share it, and each passes its OWN stream length (the cursor's
    /// <see cref="IEventCursor.End"/> for the reader path, the loaded list's count for the
    /// fallback), so the guard compares a snapshot against the same observation it came from.
    /// </para>
    /// </summary>
    private static bool TryApplySnapshot(
        ISnapshotableActor snapshotable,
        ActorSnapshot? snapshot,
        ulong streamEnd,
        out Exception? failure
    )
    {
        failure = null;

        if (snapshot is null || snapshot.Version == 0 || snapshot.Version > streamEnd)
            return false;

        try
        {
            snapshotable.RestoreSnapshot(snapshot.Version, snapshot.Payload);
            return true;
        }
        catch (Exception ex)
        {
            failure = ex;
            return false;
        }
    }

    /// <summary>
    /// Rebuild state for a fresh instance from <paramref name="events"/> (the full stream,
    /// re-read under the per-id gate).
    /// <para>
    /// When the store implements <see cref="IEventStoreSnapshot"/> and a snapshot is usable,
    /// the instance restores it and replays ONLY the events after the snapshot version —
    /// that tail is the whole point of the feature (a 79,772-event stream costs the events
    /// since the last snapshot instead of all of them). Everything else is the historical
    /// full replay.
    /// </para>
    /// <para>
    /// Snapshots are acceleration only: reading the snapshot is inside the same try as
    /// applying it, and any failure — unreadable snapshot, undecodable payload, a version past
    /// the end of the stream — is reported as a warning and DEGRADES to the full replay. It is
    /// never surfaced to the caller, because the event stream is complete and authoritative.
    /// A Mutate that throws while replaying the tail is NOT caught here: that is the same
    /// fatal aggregate fault a full replay would hit, and the caller's cleanup path owns it.
    /// </para>
    /// </summary>
    private async ValueTask<bool> RestoreOrReplayAsync(
        ActorBase actor,
        IReadOnlyList<IEvent> events
    )
    {
        var es = (IEventSourcedActor)actor;

        if (
            _eventStore is not IEventStoreSnapshot snapshotStore
            || actor is not ISnapshotableActor snapshotable
        )
        {
            es.ReplayEvents(events);
            return false;
        }

        // Reading the snapshot is part of the same degradation contract as applying it: an
        // unreadable snapshot costs a warning, never a failed rebuild.
        ActorSnapshot? snapshot;
        try
        {
            snapshot = await snapshotStore.LoadSnapshotAsync(actor.Id).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            TryLog(l =>
                l.Warning(
                    $"Actor {actor.GetType().Name} {actor.Id}: snapshot ignored, replaying the "
                        + $"full stream ({ex.Message})"
                )
            );
            es.ReplayEvents(events);
            return false;
        }

        // Version 0 describes nothing, and a version beyond the end of the stream belongs to a
        // stream that was rolled back or truncated: neither can be applied.
        if (!TryApplySnapshot(snapshotable, snapshot, (ulong)events.Count, out var failure))
        {
            if (failure is not null)
                TryLog(l =>
                    l.Warning(
                        $"Actor {actor.GetType().Name} {actor.Id}: snapshot ignored, replaying the "
                            + $"full stream ({failure.Message})"
                    )
                );
            es.ReplayEvents(events);
            return false;
        }

        var baseVersion = snapshot!.Version;

        // The tail is a zero-copy WINDOW over the store's list, not a materialized copy:
        // a store may return a lazy IReadOnlyList whose indexer deserializes on demand
        // (the file store does), and materializing here would throw that away by touching
        // every element of the head we are about to skip.
        var tail = new EventTailView(events, (int)baseVersion);
        snapshotable.ReplayEventsFrom(baseVersion, tail);
        TryLog(l =>
            l.Info(
                $"Actor {actor.GetType().Name} {actor.Id} restored from snapshot v{baseVersion}, "
                    + $"replayed {tail.Count} of {events.Count} events"
            )
        );

        // The caller's question: did the snapshot cover the WHOLE stream (nothing left to replay)?
        return tail.Count == 0;
    }

    /// <summary>
    /// Rebuild state for a fresh instance from a consistent <see cref="EventStreamSlice"/> (the
    /// non-reader path of a store that declares <see cref="ICompactedEventStore"/>).
    /// <para>
    /// The snapshot is trusted only when it is at or ABOVE the slice's BaseVersion and not past the
    /// absolute EndVersion; the tail window then starts at <c>snapshot.Version - BaseVersion</c> in the
    /// slice's own index space (events are versions <c>Base+1..End</c>). Anything else — no snapshot,
    /// a snapshot older than the base, a rejected restore, an aggregate that cannot restore snapshots —
    /// falls back to the FULL logical history through <see cref="ICompactedEventStore.LoadFullHistoryAsync"/>
    /// when the base is above zero, because replaying the hot slice alone would silently drop the
    /// archived prefix. On an uncompacted slice (<c>BaseVersion == 0</c>) the hot slice IS the stream.
    /// </para>
    /// <para>
    /// A history gap (retention removed the prefix and there is no snapshot) throws
    /// <see cref="InvalidOperationException"/> out of the escape — never a partial aggregate.
    /// </para>
    /// </summary>
    private async ValueTask<bool> RestoreOrReplaySliceAsync(ActorBase actor, EventStreamSlice slice)
    {
        var es = (IEventSourcedActor)actor;

        if (
            _eventStore is not IEventStoreSnapshot snapshotStore
            || actor is not ISnapshotableActor snapshotable
        )
        {
            if (slice.BaseVersion == 0)
            {
                es.ReplayEvents(slice.Events);
                return false;
            }

            await ReplayFullHistoryOnAsync(actor, es).ConfigureAwait(false);
            return false;
        }

        ActorSnapshot? snapshot;
        try
        {
            snapshot = await snapshotStore.LoadSnapshotAsync(actor.Id).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            TryLog(l =>
                l.Warning(
                    $"Actor {actor.GetType().Name} {actor.Id}: snapshot ignored, replaying the "
                        + $"full stream ({ex.Message})"
                )
            );
            if (slice.BaseVersion == 0)
            {
                es.ReplayEvents(slice.Events);
                return false;
            }

            await ReplayFullHistoryOnAsync(actor, es).ConfigureAwait(false);
            return false;
        }

        // A snapshot BELOW the base describes an archived prefix only: it cannot restore this slice,
        // and the missing prefix must come from the archive (escape), never from a hot-only replay.
        Exception? failure = null;
        if (
            snapshot is null
            || snapshot.Version < slice.BaseVersion
            || !TryApplySnapshot(snapshotable, snapshot, slice.EndVersion, out failure)
        )
        {
            if (failure is not null)
                TryLog(l =>
                    l.Warning(
                        $"Actor {actor.GetType().Name} {actor.Id}: snapshot ignored, replaying the "
                            + $"full stream ({failure.Message})"
                    )
                );
            else if (snapshot is not null && snapshot.Version < slice.BaseVersion)
                TryLog(l =>
                    l.Warning(
                        $"Actor {actor.GetType().Name} {actor.Id}: snapshot v{snapshot.Version} is "
                            + $"older than the stream base v{slice.BaseVersion}; replaying the full history"
                    )
                );

            if (slice.BaseVersion == 0)
            {
                es.ReplayEvents(slice.Events);
                return false;
            }

            await ReplayFullHistoryOnAsync(actor, es).ConfigureAwait(false);
            return false;
        }

        var baseVersion = snapshot!.Version;
        var tail = new EventTailView(slice.Events, (int)(baseVersion - slice.BaseVersion));
        snapshotable.ReplayEventsFrom(baseVersion, tail);
        TryLog(l =>
            l.Info(
                $"Actor {actor.GetType().Name} {actor.Id} restored from snapshot v{baseVersion}, "
                    + $"replayed {tail.Count} of {slice.Events.Count} events"
            )
        );
        return tail.Count == 0;
    }

    /// <summary>
    /// Replay the full logical history on an existing instance (the non-reader escape door). The
    /// store must declare <see cref="ICompactedEventStore"/>; a gap or a vanished stream is an
    /// <see cref="InvalidOperationException"/>, never a silently truncated state.
    /// </summary>
    private async ValueTask ReplayFullHistoryOnAsync(ActorBase actor, IEventSourcedActor es)
    {
        if (_eventStore is not ICompactedEventStore compacted)
            throw new InvalidOperationException(
                $"Actor {actor.GetType().Name} {actor.Id}: the store declares no full-history "
                    + "capability to escape to."
            );

        var slice = await compacted.LoadFullHistoryAsync(actor.Id).ConfigureAwait(false);
        if (slice is null || slice.Events.Count == 0)
            throw new InvalidOperationException(
                $"Actor {actor.GetType().Name} {actor.Id}: the stream vanished while escaping to the "
                    + "full history."
            );

        RequireFullHistoryInvariant(actor.Id, slice);
        es.ReplayEvents(slice.Events);
    }

    /// <summary>
    /// The one invariant a full-history slice must satisfy before it is replayed: versions start at 1
    /// (<c>BaseVersion == 0</c>) and the end version equals the event count. A store that breaks it is
    /// refused loudly instead of building a version-shifted aggregate.
    /// </summary>
    private static void RequireFullHistoryInvariant(Guid id, EventStreamSlice slice)
    {
        if (slice.BaseVersion != 0 || slice.EndVersion != (ulong)slice.Events.Count)
            throw new InvalidOperationException(
                $"Full-history slice for aggregate {id:D} is inconsistent: BaseVersion="
                    + $"{slice.BaseVersion}, EndVersion={slice.EndVersion}, "
                    + $"Events.Count={slice.Events.Count}. A full history must start at version 1 and "
                    + "its EndVersion must equal its event count."
            );
    }

    /// <summary>
    /// Does the stream's LAST event terminate it? The same test a reader that trusts "last event is
    /// terminal ⇒ stream is terminal" uses — asked only when a snapshot restored the WHOLE stream,
    /// because then the snapshot may cover the terminal event (the replay never saw it and the
    /// replay-derived terminal alone would resurrect the actor). Read from the END through
    /// <see cref="IEventLogTailReader"/>: one event, not a scan of the stream.
    /// <para>
    /// A store that declares no tail reader, and a tail read that fails, both degrade to "not
    /// terminal by this test" — a warning, never a failed rebuild. A terminal flush writes no
    /// snapshot, so a snapshot that covers a terminal event can only predate this feature.
    /// </para>
    /// </summary>
    private async ValueTask<bool> TailSaysTerminalAsync(EventSourcedActor actor, Guid id)
    {
        if (_eventStore is not IEventLogTailReader tailReader)
            return false;

        try
        {
            var tail = await tailReader.ReadTailAsync(id, 1).ConfigureAwait(false);
            return tail is { Events.Count: 1 } && actor.EvaluateTerminalEvent(tail.Events[0]);
        }
        catch (Exception ex)
        {
            TryLog(l =>
                l.Warning(
                    $"Actor {actor.GetType().Name} {id}: terminal tail check failed "
                        + $"({ex.Message}); replay-derived terminal state only"
                )
            );
            return false;
        }
    }

    /// <summary>
    /// Resolve a REGISTRY HIT. A registered instance appears before its initialization
    /// finishes, so a hit can hand out an actor that is still initializing - and therefore
    /// still able to remove itself (a terminal saga) or to be removed by its own init
    /// failure. Wait for init, then resolve against the CURRENT registry state.
    /// The type guard: an id is framework-owned per-actor, so a registry hit on a
    /// DIFFERENT aggregate type means the caller asked for the wrong T (e.g. querying
    /// ChatActor with a SessionActor id). Return default instead of throwing
    /// InvalidCastException so callers can fall back / degrade gracefully (regression:
    /// create_subagent's session-liveness probe died with "Specified cast is not valid").
    /// </summary>
    private async ValueTask<T?> ResolveRegisteredAsync<T>(Guid id, ActorBase registered)
        where T : IActor
    {
        if (registered is not T typed)
            return default;

        // IsCompletedSuccessfully, not IsCompleted: a FAULTED (or canceled) init task is
        // "completed" too, so the old fast path handed out a handle whose initialization
        // never finished. Only a successful init is a safe fast path; anything else goes
        // through the same resolve-after-initialization step (which awaits the outcome and
        // answers from the CURRENT registry state).
        // BEST EFFORT, not a guarantee: a failed instance is not handed out once its
        // cleanup has removed it from the registry, but "resolve" and "remove" are two
        // separate steps — a lookup that resolves inside that narrow window still finds the
        // failed instance as the registry's owner and returns it. The window closes when
        // CompleteInitializationAsync's ownership-checked removal lands.
        if (registered.InitCompletedTask.IsCompletedSuccessfully)
            return typed;

        try
        {
            await registered.InitCompletedTask.ConfigureAwait(false);
        }
        catch
        {
            // Init failed: the instance is gone (or about to be) and a replacement may
            // already own the id - resolve instead of returning a dead handle.
        }

        return ResolveAfterInitialization<T>(id, registered);
    }

    /// <summary>
    /// Resolve what the caller should receive after <paramref name="actor"/> finished
    /// initializing: the instance currently owning <paramref name="id"/>; else
    /// <paramref name="actor"/> itself when it is a terminal saga (its final state is
    /// readable and it is unregistered BY DESIGN); else <c>default</c> — an unregistered
    /// non-terminal actor is dead (stopped during init) and must not be handed out.
    /// </summary>
    private T? ResolveAfterInitialization<T>(Guid id, ActorBase actor)
        where T : IActor
    {
        if (_registry.TryGetValue(id, out var current))
            return current is T typed ? typed : default;

        // Terminal actors are unregistered BY DESIGN: a saga that completed during the lookup's own
        // init (a resume), or any EventSourcedActor whose terminal event was produced by its init.
        // The caller reads the final state from the instance.
        return actor is EventSourcedActor { IsTerminal: true } ? (T)(IActor)actor : default;
    }

    /// <summary>
    /// Mark a losing/duplicate actor copy as discarded and stop its loop so its
    /// resources are released. Shared by the GetAsync cleanup paths.
    /// </summary>
    private static async ValueTask DiscardDuplicateAsync(ActorBase actor)
    {
        actor.MarkDiscarded();
        await actor.StopAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Wire an actor into the system before it becomes visible: assign the
    /// framework-generated UUID v7 identity (actor ids are framework-owned),
    /// attach the system reference for spawn operations, route unhandled errors
    /// to the logger, and connect the event store/publisher for ES actors.
    /// Shared by <see cref="CreateAsync{T}"/> and <see cref="GetAsync{T}"/>.
    /// </summary>
    private void WireActor(ActorBase actor, Guid id)
    {
        actor.AttachToSystem(id, this);

        // The idle clock is only maintained when a sweeper will read it (see Actor.Touch).
        actor.TrackIdleActivity = _idleTimeout is not null;

        WireErrorHandler(actor);

        if (actor is EventSourcedActor es)
        {
            es.AttachPersistence(_eventStore, _publisher);
            es.AttachSnapshotPolicy(_snapshotEveryNEvents);
        }
    }

    /// <summary>
    /// Release the consumption loop gate and wait for initialization
    /// (OnReadyAsync: persist + mutate). On failure: remove the actor from the
    /// registry, stop it so its loop task terminates and is observed (RunAsync
    /// faults with the init exception) and its CTS is disposed, then rethrow the
    /// original exception. Shared by <see cref="CreateAsync{T}"/> and <see cref="GetAsync{T}"/>.
    /// </summary>
    private async ValueTask CompleteInitializationAsync(ActorBase actor, Guid id)
    {
        actor.SignalReady();

        try
        {
            await actor.InitCompletedTask.ConfigureAwait(false);
        }
        catch
        {
            // Ownership-checked removal: a blind TryRemove(id) deletes whatever currently
            // owns that id. By the time this failure surfaces, the failed instance may
            // already have been stopped and replaced in the registry by a concurrent
            // rebuild of the SAME id — deleting that entry would orphan a live actor
            // (registry-less, unreachable, never stopped). Remove only if the registered
            // instance is still THE failed one.
            // Best effort: this runs INSIDE the catch that rethrows the initialization
            // failure. A throwing sink here used to replace the original exception and skip
            // the cleanup below (a failed, never-stopped actor left registered).
            if (RemoveIfSame(id, actor))
                TryLog(l =>
                    l.Error($"Actor {actor.GetType().Name} {id} initialization failed, removed")
                );
            else
                TryLog(l =>
                    l.Warning(
                        $"Actor {actor.GetType().Name} {id} initialization failed; the registry "
                            + "entry belongs to another instance now, left untouched"
                    )
                );
            // Stop the failed actor so its loop task terminates and is observed
            // (RunAsync faults with the init exception) and its CTS is disposed.
            // Swallow: the original exception must reach the caller.
            try
            {
                await actor.StopAsync().ConfigureAwait(false);
            }
            catch
            {
                // _loopTask already faulted with the init exception
            }
            throw;
        }
    }

    /// <summary>
    /// Remove <paramref name="actor"/> from the registry only if it is still the
    /// registered instance for <paramref name="id"/>. Atomic: the key and the value are
    /// compared under the dictionary's own lock, so a concurrent replacement cannot slip
    /// between the check and the removal (a TryGetValue + TryRemove pair could).
    /// </summary>
    private bool RemoveIfSame(Guid id, ActorBase actor) =>
        ((ICollection<KeyValuePair<Guid, ActorBase>>)_registry).Remove(
            new KeyValuePair<Guid, ActorBase>(id, actor)
        );

    /// <summary>
    /// Route unhandled fire-and-forget message errors to the logger so they are
    /// not silently swallowed. Ask-style failures still fault their TCS.
    /// Without a logger the diagnostic still goes to stderr — consistent with
    /// <see cref="MediatorDomainEventPublisher"/>'s no-logger fallback: a lost
    /// command must not vanish without a trace.
    /// </summary>
    private void WireErrorHandler(ActorBase actor)
    {
        if (_logger is not null)
        {
            actor.UnhandledErrorHandler = (ex, cmd) =>
                _logger.Error(
                    $"Unhandled error in actor {actor.Id} on {cmd.GetType().Name}: {ex.Message}"
                );
            return;
        }

        actor.UnhandledErrorHandler = (ex, cmd) =>
            Console.Error.WriteLine(
                $"[PicoActor] Unhandled error in actor {actor.Id} on {cmd.GetType().Name}: {ex.Message}"
            );
    }

    // ═══════════════════════════════════════════════════════════
    // Messaging
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public void Send(Guid id, ICommand command)
    {
        if (!_registry.TryGetValue(id, out var actor))
            throw new KeyNotFoundException($"Actor {id} not found.");

        // A closed mailbox means the actor is stopping but not yet removed from the
        // registry (stop-race window). Fail loud — a silently dropped command is worse.
        if (!actor.Post(new Envelope { Command = command }))
            throw new InvalidOperationException(
                $"Actor {id} is stopping; the command was not delivered."
            );
    }

    /// <inheritdoc/>
    public async ValueTask<TResult> AskAsync<TResult>(Guid id, ICommand command)
    {
        if (!_registry.TryGetValue(id, out var actor))
            throw new KeyNotFoundException($"Actor {id} not found.");

        var tcs = new TaskCompletionSource<object?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        if (!actor.Post(new Envelope { Command = command, Tcs = tcs }))
            tcs.TrySetException(new InvalidOperationException($"Actor {id} is stopping."));

        var result = await tcs.Task.ConfigureAwait(false);

        // Result-shape guard: `(TResult)result!` used to throw a bare
        // NullReferenceException when the handler produced null for a value-type
        // result. Keep null valid for reference/nullable results, and fail with a
        // diagnostic InvalidCastException otherwise.
        if (result is TResult typed)
            return typed;
        if (result is null && default(TResult) is null)
            return default!;

        throw new InvalidCastException(
            $"AskAsync<{typeof(TResult).Name}> on actor {id} with {command.GetType().Name}: "
                + $"the handler produced {(result is null ? "no value (null)" : result.GetType().Name)}."
        );
    }

    // ═══════════════════════════════════════════════════════════
    // Lifecycle
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public async ValueTask StopAsync(Guid id)
    {
        if (!_registry.TryRemove(id, out var actor))
            return; // Idempotent: already stopped or never existed

        // Signal the stop BEFORE anything else. The registry entry is already gone, so a
        // loop kept alive by a report that throws (or hangs) is unreachable for the rest
        // of the process lifetime — no later sweep, StopAllAsync included, could ever find
        // it again. The diagnostics are therefore best effort (TryLog swallows a broken
        // sink) and come after the signal.
        actor.SignalStop();
        TryLog(l => l.Info($"Stopping actor {id}"));

        if (_stopTimeout is not { } timeout)
        {
            // Default: unbounded — a faulted loop rethrows here, as it always has.
            await actor.StopAsync().ConfigureAwait(false);
        }
        else
        {
            // Bounded wait: a handler that does not observe its stop token keeps the loop
            // alive and used to hang this call (and therefore host shutdown) forever. Give
            // up waiting instead — the loop cannot be aborted, but it is already unreachable
            // (registry entry removed above, mailbox closed, token cancelled). Only
            // TimeoutException is caught: a faulted loop still propagates, as in the
            // unbounded path.
            try
            {
                await actor.StopAsync().AsTask().WaitAsync(timeout).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                TryLog(l =>
                    l.Warning($"actor {id} did not stop within {timeout}; abandoning the wait")
                );
                return;
            }
        }

        TryLog(l => l.Info($"Actor {id} stopped"));
    }

    /// <inheritdoc/>
    public void RequestStop(Guid id)
    {
        if (!_registry.TryRemove(id, out var actor))
            return; // Idempotent: already stopped or never existed

        // Same ordering as StopAsync: signal first, report afterwards (best effort).
        actor.SignalStop();
        TryLog(l => l.Info($"Stopping actor {id} (requested)"));
    }

    /// <summary>
    /// <see cref="IActorPassivationHost"/>: the ownership-checked stop a passivation requests.
    /// <para>
    /// The compare-and-remove is the whole point. <see cref="RequestStop"/> removes by id, and a
    /// passivation request is consumed by a loop that may be a LOST instance: if the id has
    /// already been rebuilt into a replacement, removing it by id would orphan that live actor
    /// (unreachable, loop still running) and destroy a perfectly good rebuild. Only the instance
    /// that asked is stopped; anything else answers false and is left alone.
    /// </para>
    /// </summary>
    bool IActorPassivationHost.TryRequestStop(Guid id, IActor expected)
    {
        if (expected is not ActorBase actor)
            return false;

        if (!RemoveIfSame(id, actor))
            return false;

        // Same ordering as StopAsync/RequestStop: signal first, report afterwards (best effort).
        actor.SignalStop();
        TryLog(l => l.Info($"Stopping actor {id} (passivated)"));
        return true;
    }

    /// <summary>
    /// Gracefully stop every registered actor (host disposal must not leak actor
    /// loops/CTSs until process exit). Best effort: this method does NOT throw — a failing
    /// actor is reported through the logger and the remaining ones are still stopped.
    /// The wait per actor is bounded by <see cref="ActorSystemOptions.StopTimeout"/> when it
    /// is configured (enforced inside <see cref="StopAsync"/>, which also reports and
    /// abandons a timed-out actor), so a handler that ignores its stop token cannot hang
    /// the shutdown.
    /// Drains the registry in rounds (bounded) instead of sweeping one snapshot, so an
    /// actor that registers while the shutdown runs is stopped too. Creation is refused
    /// (<see cref="CreateAsync{T}"/>) and lookups return default for the duration of the
    /// call; the stopping window closes when it returns.
    /// The idle sweeper is cancelled first and awaited to a stop, so no passivation can run
    /// concurrently with the shutdown; it is not restarted afterwards.
    /// </summary>
    public async ValueTask StopAllAsync()
    {
        // Count, do not flag: a concurrent mass stop must not be able to close the window
        // by returning first — the window closes when the last call returns.
        Interlocked.Increment(ref _stopping);
        try
        {
            // The idle sweeper is cancelled FIRST and awaited to a stop: a sweep running
            // concurrently with the mass stop would reclaim actors out from under it (and could
            // hand a fresh passivation request to an actor whose resources are being released).
            await StopIdleSweeperAsync().ConfigureAwait(false);

            // Bounded: each round stops everything registered at its start, so a registry
            // that keeps gaining actors (a concurrent CreateAsync that already passed its
            // check) is retried a few times and then reported instead of spinning forever.
            for (var round = 0; round < 10; round++)
            {
                if (_registry.IsEmpty)
                    return;

                foreach (var id in _registry.Keys.ToList())
                {
                    // Per-actor isolation: one failing stop (a faulted loop, a throwing log
                    // sink) must not leave every later actor running.
                    try
                    {
                        await StopAsync(id).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        // The report is diagnostics, not control flow: a sink that throws
                        // must not resurrect the exception this method promises not to throw.
                        TryLog(l =>
                            l.Error($"Stopping actor {id} failed during shutdown: {ex.Message}")
                        );
                    }
                }
            }

            if (!_registry.IsEmpty)
                TryLog(l =>
                    l.Warning(
                        $"{_registry.Count} actor(s) still registered after shutdown attempts"
                    )
                );
        }
        finally
        {
            // The window ends with the LAST call: a host (or a test) that keeps the system
            // alive after a mass stop can create actors again.
            Interlocked.Decrement(ref _stopping);
        }
    }

    /// <summary>
    /// Best-effort diagnostic: report through the logger without letting a failing sink
    /// escape (shutdown reporting must never become a shutdown failure).
    /// </summary>
    private void TryLog(Action<ILogger> report)
    {
        if (_logger is null)
            return;

        try
        {
            report(_logger);
        }
        catch
        {
            // Diagnostics only: a broken sink is not a reason to fail the caller.
        }
    }

    /// <inheritdoc/>
    public ValueTask<ArchiveOutcome> TryArchiveAsync<T>(Guid actorId)
        where T : IActor => TryArchiveAsync(typeof(T), actorId);

    /// <inheritdoc/>
    public async ValueTask<ArchiveOutcome> TryArchiveAsync(Type actorType, Guid actorId)
    {
        ArgumentNullException.ThrowIfNull(actorType);

        // Capability first: a store that cannot archive has no answer to give, and the caller's
        // configuration is wrong — say so instead of returning a misleading NotFound.
        if (_eventStore is not IArchivedStreamStore archivedStore)
            throw new InvalidOperationException(
                "The event store does not implement IArchivedStreamStore: archiving is an optional "
                    + "capability the store must declare."
            );

        if (_eventStore is not IEventLogTailReader tailReader)
            throw new InvalidOperationException(
                "The event store does not implement IEventLogTailReader: the last event of the stream "
                    + "is what the framework gate reads to decide whether the stream is terminal."
            );

        // Terminality is a mechanism of event-sourced actors only: anything else has no stream and no
        // predicate to ask, so the gate cannot authorize a move.
        if (!typeof(EventSourcedActor).IsAssignableFrom(actorType))
            throw new InvalidOperationException(
                $"{actorType.Name} is not an EventSourcedActor: only an event-sourced stream has a "
                    + "terminal predicate, so the framework cannot decide whether it may be archived."
            );

        if (await archivedStore.IsArchivedAsync(actorId).ConfigureAwait(false))
            return ArchiveOutcome.AlreadyArchived;

        var tail = await tailReader.ReadTailAsync(actorId, 1).ConfigureAwait(false);
        if (tail is null || tail.Events.Count == 0)
            return ArchiveOutcome.NotFound;

        // The SAME predicate the runtime asks while applying events and while refusing to resurrect:
        // static ITerminalEvent OR a conditional actor override. A non-terminal stream is left alone.
        if (!IsTerminalEvent(actorType, tail.Events[^1]))
            return ArchiveOutcome.NotTerminal;

        return await archivedStore.TryArchiveAsync(actorId).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public bool IsTerminalEvent<T>(IEvent @event)
        where T : IActor => IsTerminalEvent(typeof(T), @event);

    /// <inheritdoc/>
    public bool IsTerminalEvent(Type actorType, IEvent @event)
    {
        ArgumentNullException.ThrowIfNull(actorType);
        ArgumentNullException.ThrowIfNull(@event);

        // Terminality is a mechanism of event-sourced actors only: anything else has no
        // stream and no predicate to ask.
        if (!typeof(EventSourcedActor).IsAssignableFrom(actorType))
            return false;

        if (!_terminalProbes.TryGetValue(actorType, out var probe))
        {
            if (!_rebuildFactories.TryGetValue(actorType, out var factory))
                throw new InvalidOperationException(
                    $"No rebuild factory registered for {actorType.Name}: "
                        + "IsTerminalEvent asks the actor's terminal predicate through the same "
                        + "rebuild factory GetAsync uses. Register the type with a rebuildFactory."
                );

            // Unwired probe: no id, no system, no store, no replay, no command dispatched.
            // Marking it discarded before the stop makes its gated loop exit without running
            // OnReadyAsync or OnInitialized; the predicate itself stays callable.
            var created = (EventSourcedActor)factory();
            created.MarkDiscarded();
            created.SignalStop();
            if (!_terminalProbes.TryAdd(actorType, created))
                _terminalProbes.TryGetValue(actorType, out created!);
            probe = created;
        }

        return probe.EvaluateTerminalEvent(@event);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<Guid>> FindAggregateIds(
        string firstEventType,
        Func<IEvent, bool> firstEventMatch
    )
    {
        if (_eventStore is not IEventStoreEnumerator enumerator)
            return Array.Empty<Guid>();

        var result = new List<Guid>();
        foreach (
            var id in await enumerator.ListAggregateIdsAsync(firstEventType).ConfigureAwait(false)
        )
        {
            var first = await PeekFirstAsync(id).ConfigureAwait(false);
            if (first is not null && firstEventMatch(first))
                result.Add(id);
        }
        return result;
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<SagaResumeResult>> ResumeInterruptedSagasAsync<TSaga>(
        string firstEventType,
        Func<IEvent, bool>? firstEventMatch = null,
        Action<Exception, Guid>? onItemError = null
    )
        where TSaga : SagaActor
    {
        if (_eventStore is not IEventStoreEnumerator enumerator)
            return Array.Empty<SagaResumeResult>();

        var match = firstEventMatch ?? (_ => true);
        var results = new List<SagaResumeResult>();
        foreach (
            var id in await enumerator.ListAggregateIdsAsync(firstEventType).ConfigureAwait(false)
        )
        {
            try
            {
                // First-event match first (peek only — no full-file read), so a
                // non-matching stream is skipped without a rebuild.
                var first = await PeekFirstAsync(id).ConfigureAwait(false);
                if (first is null || !match(first))
                    continue;

                // Active hit → classify directly without rebuilding; already terminal
                // before rebuild → GetAsync returns null, skip; new terminal state
                // from resume → read from the returned instance
                var saga = await GetAsync<TSaga>(id).ConfigureAwait(false);
                if (saga is null)
                    continue;

                if (saga.IsCompleted)
                    results.Add(new SagaResumeResult(id, SagaResumeStatus.Completed));
                else if (saga.IsFailed)
                    results.Add(
                        new SagaResumeResult(id, SagaResumeStatus.Failed, saga.FailedReason)
                    );
                else
                    results.Add(new SagaResumeResult(id, SagaResumeStatus.Running));
            }
            catch (Exception ex)
            {
                if (onItemError is null)
                    throw;
                onItemError(ex, id);
            }
        }
        return results;
    }

    /// <inheritdoc/>
    public async ValueTask<SagaExecution<TResult>> ExecuteSaga<TSaga, TResult>(ICommand command)
        where TSaga : SagaActor
    {
        var saga = await CreateAsync<TSaga>(command).ConfigureAwait(false);
        var result = await AskAsync<TResult>(saga.Id, command).ConfigureAwait(false);
        return new SagaExecution<TResult>(saga.Id, result);
        // SagaExecutionException propagates through AskAsync after SagaActor.ProcessAsync
        // faults the TCS. Saga auto-stops via SagaActor.ProcessAsync → ScheduleStop.
    }

    // ═══════════════════════════════════════════════════════════
    // Passivation (idle actor reclamation)
    // ═══════════════════════════════════════════════════════════

    /// <summary>
    /// How many passivation requests this system has issued (<see cref="SweepIdleActorsAsync"/>).
    /// Diagnostics only: the request is queued, so a count that exceeds the number of actors now
    /// missing is normal (repeated sweeps may request the same actor again).
    /// </summary>
    public long PassivatedCount => Interlocked.Read(ref _passivatedCount);

    /// <summary>
    /// How many SUCCESSFUL rebuilds from the event stream <see cref="GetAsync{T}"/> has performed.
    /// That includes every reactivation of a passivated actor, but not only those: a manual
    /// <c>GetAsync</c> of an id nobody owns (crash recovery, a saga resume, an operator probe)
    /// counts here too. Together with <see cref="PassivatedCount"/> — which counts passivation
    /// requests issued — this is the memory-vs-latency trade the feature makes: passivation buys
    /// memory with a replay.
    /// </summary>
    public long ReactivatedCount => Interlocked.Read(ref _reactivatedCount);

    /// <summary>
    /// Reclaim the state of every idle, REBUILDABLE event-sourced actor, once.
    /// <para>
    /// No-op when <see cref="ActorSystemOptions.IdleTimeout"/> is null (the default: passivation
    /// disabled) and while the system is stopping. The background sweeper calls this on every
    /// tick; tests and operators can call it directly to make the timing explicit — the method is
    /// idempotent and safe to call any number of times, including for ids that are already gone.
    /// </para>
    /// <para>
    /// A candidate must be: an <c>EventSourcedActor</c> whose concrete type has a registered
    /// rebuild factory, whose <see cref="Abs.EventSourcedActor.CanBePassivated"/> is true (a
    /// <see cref="SagaActor"/> opts out — waiting is its job), initialized successfully, neither
    /// processing nor backed up, and idle for at least the configured budget. Candidates are asked
    /// to passivate — they are never stopped from the outside: the request is a mailbox sentinel,
    /// so the actor reclaims itself at a message boundary and the registry entry disappears before
    /// its loop exits.
    /// </para>
    /// </summary>
    public ValueTask SweepIdleActorsAsync()
    {
        if (_idleTimeout is not { } idleTimeout || Volatile.Read(ref _stopping) > 0)
            return default;

        var now = DateTime.UtcNow;

        // Enumerating a ConcurrentDictionary is a snapshot: an actor that registers or leaves
        // during the sweep cannot break the iteration.
        foreach (var entry in _registry)
        {
            // Re-checked per candidate: a mass stop may have begun while this sweep runs.
            if (Volatile.Read(ref _stopping) > 0)
                return default;

            if (!IsPassivationCandidate(entry.Value, now, idleTimeout))
                continue;

            var idle = now - entry.Value.LastActivityUtc;

            // The request is a mailbox WRITE, and a closed mailbox refuses it (the actor is
            // stopping; its registry entry is about to disappear or already belongs to another
            // instance). Counting or logging a reclaim that was never queued would make the
            // diagnostics lie, so the sweep moves on instead.
            if (!entry.Value.RequestPassivation())
                continue;

            Interlocked.Increment(ref _passivatedCount);

            // Best effort: a broken sink must never leave a half-decided sweep behind.
            var type = entry.Value.GetType().Name;
            var id = entry.Key;
            TryLog(l => l.Info($"Passivating idle actor {type} {id} after {idle} idle"));
        }

        return default;
    }

    /// <summary>
    /// Every rule that keeps an actor in memory, in the order that matters. A miss on any of them
    /// is a hard "no": reclaiming a state that cannot be rebuilt is data loss, and reclaiming an
    /// actor that is working (or has work queued) is a lost command.
    /// </summary>
    private bool IsPassivationCandidate(ActorBase actor, DateTime now, TimeSpan idleTimeout)
    {
        // 1. Only an event-sourced actor has a stream to come back from.
        if (actor is not EventSourcedActor eventSourced)
            return false;

        // 2. ... and only if THIS concrete type can be rebuilt: GetAsync looks the factory up by
        //    the requested type, so an ES actor registered without one is not rebuildable.
        if (!_rebuildFactories.ContainsKey(eventSourced.GetType()))
            return false;

        // 3. The actor type must allow it. A saga waiting for an external reply is idle BY
        //    DEFINITION, so the clock is the wrong question for it: reclaiming a live saga
        //    strands its coordination state (the reply arrives at an id nobody owns).
        if (!eventSourced.CanBePassivated)
            return false;

        // 4. A registered instance appears BEFORE its initialization finishes (replay, saga
        //    resume). Reclaiming it then would throw away work in progress.
        if (!eventSourced.InitCompletedTask.IsCompletedSuccessfully)
            return false;

        // 5. A working actor, or one with queued work, is not idle whatever the clock says.
        if (eventSourced.IsProcessing || eventSourced.PendingCount > 0)
            return false;

        // 6. Finally the idle clock itself.
        return now - eventSourced.LastActivityUtc >= idleTimeout;
    }

    /// <summary>
    /// The background sweeper, started once at construction when an idle budget is configured.
    /// Best effort by construction: a failing sweep is reported and the next tick tries again —
    /// a diagnostic bug must never silently disable memory reclamation for the whole process.
    /// Cancelled and awaited by <see cref="StopAllAsync"/>.
    /// </summary>
    private async Task SweepIdleActorsLoopAsync(CancellationToken ct)
    {
        try
        {
            using var timer = new PeriodicTimer(_idleSweepInterval);
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                try
                {
                    await SweepIdleActorsAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    TryLog(l => l.Warning($"Idle actor sweep failed: {ex.Message}"));
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Expected on StopAllAsync.
        }
    }

    /// <summary>
    /// Cancel the sweeper (if any) and wait for it to leave. Idempotent: the loop finishes once,
    /// and a second mass stop simply re-awaits it. Passivation stays off afterwards — the system
    /// can still be used (create/lookup), but without reclamation until a new system is built.
    /// </summary>
    private async ValueTask StopIdleSweeperAsync()
    {
        if (_idleSweepCts is null || _idleSweepLoop is null)
            return;

        try
        {
            await _idleSweepCts.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // A previous mass stop already disposed it: cancellation is done.
        }

        try
        {
            await _idleSweepLoop.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The loop's own cancellation path.
        }

        _idleSweepCts.Dispose();
    }

    /// <summary>
    /// Bookkeeping for a successful rebuild from the stream (called from the GetAsync rebuild
    /// path). <see cref="ReactivatedCount"/> is the other half of the passivation trade.
    /// </summary>
    private void NoteReactivated() => Interlocked.Increment(ref _reactivatedCount);

    /// <summary>
    /// Per-id single-flight gate for <see cref="GetAsync{T}"/>: rebuild + initialization of
    /// one id run one caller at a time. The gate carries no state — every caller re-reads
    /// the stream under it (see GetAsync), so "who went first" never has to be inferred.
    /// </summary>
    /// <summary>
    /// Zero-copy window over a store list: <c>[from, source.Count)</c>. Only the elements a
    /// caller actually touches are read, so a store whose indexer deserializes lazily pays
    /// for the replayed tail and nothing else. Works with any <see cref="IReadOnlyList{T}"/>
    /// because it never enumerates the head.
    /// </summary>
    private sealed class EventTailView(IReadOnlyList<IEvent> source, int from)
        : IReadOnlyList<IEvent>
    {
        public IEvent this[int index] => source[from + index];

        public int Count => source.Count - from;

        public IEnumerator<IEvent> GetEnumerator()
        {
            for (var i = from; i < source.Count; i++)
                yield return source[i];
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() =>
            GetEnumerator();
    }

    private sealed class RebuildGate
    {
        public SemaphoreSlim Semaphore { get; } = new(1, 1);
    }

    /// <summary>
    /// Bounded per-id table of <see cref="RebuildGate"/>s (LRU, capacity
    /// <see cref="Capacity"/>). A gate is dropped only when nobody is waiting on or holding
    /// it, so a dropped id always starts a fresh single-flight group: concurrent callers
    /// either share the same gate, or one starts a new group only after the previous one
    /// finished - two groups for one id can never overlap.
    /// <para>
    /// This deliberately differs from the in-memory store's per-actor gate dictionary
    /// (<c>InMemoryEventStore._locks</c>, in the <c>PicoActor.EventStore.InMemory</c> package),
    /// which stays unbounded: its keys are aggregates that actually have streams (bounded by
    /// stored data), while this table is keyed by caller-supplied ids, including ids that do not
    /// exist. Lookups must not grow process memory without bound; the JSONL store bounds its own
    /// gate table the same way (<c>MaxAggregateLocks</c>).
    /// </para>
    /// </summary>
    private sealed class RebuildGateTable
    {
        internal const int Capacity = 1024;

        private readonly object _sync = new();
        private readonly Dictionary<Guid, Entry> _entries = new();
        private readonly LinkedList<Guid> _recent = new();

        internal int Count
        {
            get
            {
                lock (_sync)
                    return _entries.Count;
            }
        }

        public RebuildGate Acquire(Guid id)
        {
            lock (_sync)
            {
                if (_entries.TryGetValue(id, out var existing))
                {
                    _recent.Remove(existing.Node);
                    _recent.AddFirst(existing.Node);
                    existing.Waiters++;
                    return existing.Gate;
                }

                var gate = new RebuildGate();
                var node = _recent.AddFirst(id);
                _entries.Add(
                    id,
                    new Entry
                    {
                        Gate = gate,
                        Node = node,
                        Waiters = 1,
                    }
                );
                Trim();
                return gate;
            }
        }

        /// <summary>The caller acquired the semaphore; it is now holding the gate.</summary>
        public void Entered(Guid id)
        {
            lock (_sync)
            {
                if (!_entries.TryGetValue(id, out var entry))
                    return;
                entry.Waiters--;
                entry.Holders++;
            }
        }

        /// <summary>The caller released the semaphore and no longer touches the gate.</summary>
        public void Exited(Guid id)
        {
            lock (_sync)
            {
                if (!_entries.TryGetValue(id, out var entry))
                    return;
                entry.Holders--;
                _recent.Remove(entry.Node);
                _recent.AddFirst(entry.Node);
            }
        }

        private void Trim()
        {
            var node = _recent.Last;
            while (_entries.Count > Capacity && node is not null)
            {
                var previous = node.Previous;
                if (
                    _entries.TryGetValue(node.Value, out var entry)
                    && entry.Waiters == 0
                    && entry.Holders == 0
                )
                {
                    _entries.Remove(node.Value);
                    _recent.Remove(node);
                    entry.Gate.Semaphore.Dispose();
                }

                node = previous;
            }
        }

        private sealed class Entry
        {
            public required RebuildGate Gate { get; init; }
            public required LinkedListNode<Guid> Node { get; init; }
            public int Waiters;
            public int Holders;
        }
    }
}

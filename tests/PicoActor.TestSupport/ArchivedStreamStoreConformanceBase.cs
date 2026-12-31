using PicoActor.Abs;

namespace PicoActor.TestSupport;

/// <summary>
/// Conformance contract every <see cref="IArchivedStreamStore"/> implementation must satisfy. It is
/// written against the ABS capability and the real <see cref="ActorSystem"/>, so any store (the JSONL
/// store today, a future durable store) proves its archive/restore semantics by inheriting this class
/// instead of re-deriving them from the docs.
/// <para>
/// The store is seen twice: as the <see cref="IEventStore"/> whose stream view must agree with the
/// archive, and as the optional <see cref="IArchivedStreamStore"/> capability it declares. The seeded
/// streams carry <see cref="SSnapshotAdded"/> events and end on <see cref="SSnapshotEnded"/> (the
/// terminal conformance event), so a test can ask both the store-level move and the framework's
/// terminal gate about the same stream.
/// </para>
/// </summary>
public abstract class ArchivedStreamStoreConformanceBase
{
    /// <summary>The store under test paired with the same instance viewed as the archive capability.</summary>
    protected abstract (IEventStore Store, IArchivedStreamStore Archived) Create();

    /// <summary>
    /// Put a COPY of an already-archived stream's hot half back in the hot root — the "two halves of
    /// one history" shape a copied directory or an interrupted move leaves behind. Implementations
    /// that cannot produce it must fail loudly rather than silently pass the conflict test.
    /// </summary>
    protected abstract Task DuplicateColdStreamIntoHotAsync(Guid actorId);

    /// <summary>
    /// The runtime that reads this store. The base registers <see cref="ConformanceTerminalActor"/>
    /// with a rebuild factory so the framework can rebuild a stream (and refuse an archived one).
    /// </summary>
    protected virtual IActorSystem CreateSystem(IEventStore store)
    {
        var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
        system.Register<ConformanceTerminalActor>(
            _ => new ConformanceTerminalActor(),
            () => new ConformanceTerminalActor()
        );
        return system;
    }

    private static async Task<Guid> SeedAsync(IEventStore store, params IEvent[] events)
    {
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, events);
        return id;
    }

    /// <summary>
    /// A finished stream: <paramref name="before"/> delta events followed by the terminal event.</summary>
    private static Task<Guid> SeedTerminalAsync(IEventStore store, int before = 1)
    {
        var events = new List<IEvent>(before + 1);
        for (var i = 1; i <= before; i++)
            events.Add(new SSnapshotAdded(i));
        events.Add(new SSnapshotEnded("done"));
        return SeedAsync(store, [.. events]);
    }

    [Test, Timeout(20000)]
    public async Task MissingId_IsNotArchived_ArchiveIsNotFound_RestoreIsFalse(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (_, archived) = Create();
        var id = Guid.NewGuid();

        await Assert.That(await archived.IsArchivedAsync(id)).IsFalse();
        await Assert.That(await archived.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.NotFound);
        await Assert.That(await archived.TryRestoreAsync(id)).IsFalse();
        await Assert.That((await archived.ListArchivedAsync()).Count).IsEqualTo(0);
        await Assert.That((await archived.ListArchivedAsync("NoSuchKind")).Count).IsEqualTo(0);
    }

    [Test, Timeout(30000)]
    public async Task Archive_MakesHotLoadEmpty_RefusesAppend_AndNeverResurrectsThroughGetAsync(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, archived) = Create();
        var id = await SeedTerminalAsync(store);
        var version = (ulong)(await store.LoadAsync(id)).Count;

        await Assert.That(await archived.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        await Assert.That(await archived.IsArchivedAsync(id)).IsTrue();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(0);

        // The archived stream is closed to appends: restoring it first is the only way back.
        await Assert
            .That(async () => await store.AppendAsync(id, version, [new SSnapshotAdded(9)]))
            .Throws<InvalidOperationException>();

        var system = CreateSystem(store);
        try
        {
            await Assert.That(await system.GetAsync<ConformanceTerminalActor>(id)).IsNull();
        }
        finally
        {
            await system.StopAllAsync();
        }
    }

    [Test, Timeout(30000)]
    public async Task Restore_RoundTripsEventsVersionSnapshot_AndReopensAppends(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, archived) = Create();
        var id = await SeedTerminalAsync(store, before: 2);
        var before = await store.LoadAsync(id);
        var version = (ulong)before.Count;

        if (store is IEventStoreSnapshot snapshots)
            await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(version, [7, 8, 9]));

        await Assert.That(await archived.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        await Assert.That(await archived.TryRestoreAsync(id)).IsTrue();
        await Assert.That(await archived.IsArchivedAsync(id)).IsFalse();

        var after = await store.LoadAsync(id);
        await Assert.That(after.Count).IsEqualTo(before.Count);
        for (var i = 0; i < before.Count; i++)
            await Assert.That(after[i]).IsEqualTo(before[i]);

        if (store is IEventLogReader reader)
            await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(version);

        if (store is IEventStoreSnapshot snapshotsAfter)
        {
            var snapshot = await snapshotsAfter.LoadSnapshotAsync(id);
            await Assert.That(snapshot).IsNotNull();
            await Assert.That(snapshot!.Version).IsEqualTo(version);
            await Assert.That(snapshot.Payload.SequenceEqual(new byte[] { 7, 8, 9 })).IsTrue();
        }

        // The restored stream is open again: an append at the restored version succeeds.
        var next = await store.AppendAsync(id, version, [new SSnapshotAdded(5)]);
        await Assert.That(next).IsEqualTo(version + 1);
    }

    [Test, Timeout(30000)]
    public async Task ListArchived_FiltersByStreamKind_AndNullListsEveryArchivedId(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, archived) = Create();

        // First event type is the stream kind: one stream starts on the delta, one on the terminal.
        var deltaFirst = await SeedTerminalAsync(store, before: 1);
        var terminalFirst = await SeedAsync(store, new SSnapshotEnded("only"));
        var stillHot = await SeedTerminalAsync(store, before: 1);

        await Assert
            .That(await archived.TryArchiveAsync(deltaFirst))
            .IsEqualTo(ArchiveOutcome.Archived);
        await Assert
            .That(await archived.TryArchiveAsync(terminalFirst))
            .IsEqualTo(ArchiveOutcome.Archived);

        var all = await archived.ListArchivedAsync();
        await Assert.That(all.Count).IsEqualTo(2);
        await Assert.That(all).Contains(deltaFirst);
        await Assert.That(all).Contains(terminalFirst);
        await Assert.That(all).DoesNotContain(stillHot);

        var deltaKind = await archived.ListArchivedAsync(nameof(SSnapshotAdded));
        await Assert.That(deltaKind.Count).IsEqualTo(1);
        await Assert.That(deltaKind).Contains(deltaFirst);

        var terminalKind = await archived.ListArchivedAsync(nameof(SSnapshotEnded));
        await Assert.That(terminalKind.Count).IsEqualTo(1);
        await Assert.That(terminalKind).Contains(terminalFirst);

        await Assert.That((await archived.ListArchivedAsync("NoSuchKind")).Count).IsEqualTo(0);
    }

    [Test, Timeout(30000)]
    public async Task Archive_IsIdempotent_SecondCallAnswersAlreadyArchived(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, archived) = Create();
        var id = await SeedTerminalAsync(store);

        await Assert.That(await archived.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        await Assert
            .That(await archived.TryArchiveAsync(id))
            .IsEqualTo(ArchiveOutcome.AlreadyArchived);
        await Assert.That(await archived.IsArchivedAsync(id)).IsTrue();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(0);
    }

    [Test, Timeout(30000)]
    public async Task ConcurrentArchive_OneWins_TheRestSeeAlreadyArchived_AndRestoreIsSingleShot(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, archived) = Create();
        var id = await SeedTerminalAsync(store, before: 2);
        var expectedCount = (await store.LoadAsync(id)).Count;

        var outcomes = await Task.WhenAll(
            archived.TryArchiveAsync(id).AsTask(),
            archived.TryArchiveAsync(id).AsTask()
        );
        await Assert.That(outcomes.Count(o => o == ArchiveOutcome.Archived)).IsEqualTo(1);
        await Assert.That(outcomes.Count(o => o == ArchiveOutcome.AlreadyArchived)).IsEqualTo(1);
        await Assert.That(await archived.IsArchivedAsync(id)).IsTrue();

        var restored = await Task.WhenAll(
            archived.TryRestoreAsync(id).AsTask(),
            archived.TryRestoreAsync(id).AsTask()
        );
        await Assert.That(restored.Count(ok => ok)).IsEqualTo(1);
        await Assert.That(restored.Count(ok => !ok)).IsEqualTo(1);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(expectedCount);
    }

    [Test, Timeout(30000)]
    public async Task BothHalvesPresent_ArchiveAndRestoreRefuse_AndNeitherHalfIsLost(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, archived) = Create();
        var id = await SeedTerminalAsync(store, before: 2);
        var expectedCount = (await store.LoadAsync(id)).Count;

        await Assert.That(await archived.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        await DuplicateColdStreamIntoHotAsync(id);

        // Two halves of one history are never merged: both moves refuse loudly.
        await Assert
            .That(async () => await archived.TryArchiveAsync(id))
            .Throws<InvalidOperationException>();
        await Assert
            .That(async () => await archived.TryRestoreAsync(id))
            .Throws<InvalidOperationException>();

        // Neither half was deleted: the cold side is still listed and archived, the hot side readable.
        await Assert.That(await archived.IsArchivedAsync(id)).IsTrue();
        await Assert.That(await archived.ListArchivedAsync()).Contains(id);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(expectedCount);
    }
}

/// <summary>
/// The actor the archive conformance suite rebuilds through the runtime: any stream it replays
/// whose last event is the terminal conformance event ends as a terminal aggregate.
/// </summary>
internal sealed class ConformanceTerminalActor : EventSourcedActor
{
    public ConformanceTerminalActor() { }

    public ConformanceTerminalActor(ConformanceSeed command)
        : base(command)
    {
        _ = command;
    }

    protected override ValueTask<object?> OnMessageAsync(ICommand command) => default;

    protected override void Mutate(IEvent @event) { }
}

internal sealed record ConformanceSeed : ICommand;

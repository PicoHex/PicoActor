using PicoActor.Abs;

namespace PicoActor.TestSupport;

/// <summary>
/// Conformance contract every <see cref="ICompactedEventStore"/> implementation must satisfy. Written
/// against the ABS capability, the existing read ports and the real <see cref="ActorSystem"/>, so any
/// store that declares bounded history proves its base/segment/escape semantics by inheriting this
/// class instead of re-deriving them from the docs.
/// <para>
/// The seeded streams carry <see cref="SSnapshotAdded"/> events (the sum of their deltas is the
/// aggregate state) and optionally end on <see cref="SSnapshotEnded"/> (the terminal conformance
/// event). Every test gets a FRESH store through <see cref="Create"/>; the three fixture hooks exist
/// so the crash windows and snapshot deletion are arranged through the store's medium instead of
/// being simulated in memory.
/// </para>
/// </summary>
public abstract class CompactedStreamStoreConformanceBase
{
    /// <summary>
    /// A fresh store paired with every view a rebuild can use: the write port, the compaction
    /// capability, the cursor/tail read ports and the snapshot store — all the same instance.
    /// </summary>
    protected abstract (
        IEventStore Store,
        ICompactedEventStore Compacted,
        IEventLogReader Reader,
        IEventLogTailReader Tail,
        IEventStoreSnapshot Snapshots
    ) Create();

    /// <summary>Remove the durable snapshot of <paramref name="actorId"/> (the escape-door fixture).</summary>
    protected abstract Task RemoveSnapshotAsync(Guid actorId);

    /// <summary>
    /// Arrange the crash window "manifest updated, hot stream not yet rewritten" for a cut at
    /// <paramref name="atVersion"/>: the manifest reports the new base and segment while the hot
    /// stream still holds the previous bytes.
    /// </summary>
    protected abstract Task ArrangeManifestAheadOfHotAsync(Guid actorId, ulong atVersion);

    /// <summary>
    /// Arrange the crash window "segment written, manifest not updated" for a cut at
    /// <paramref name="atVersion"/>: an orphan segment exists on disk while the manifest and the hot
    /// stream still describe the previous state.
    /// </summary>
    protected abstract Task ArrangeSegmentOrphanAsync(Guid actorId, ulong atVersion);

    /// <summary>The runtime that reads this store, with the probe aggregate registered.</summary>
    protected virtual IActorSystem CreateSystem(IEventStore store)
    {
        var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
        system.Register<CompactionProbeActor>(
            command => new CompactionProbeActor(command),
            () => new CompactionProbeActor()
        );
        return system;
    }

    // ── Helpers ─────────────────────────────────────────────────────────────────────────────────

    protected static byte[] ProbePayload(int value) => BitConverter.GetBytes(value);

    private static async Task<Guid> SeedAsync(IEventStore store, params IEvent[] events)
    {
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, events);
        return id;
    }

    /// <summary>Seed a fresh stream with deltas <paramref name="from"/> .. <paramref name="to"/>.</summary>
    private static Task<Guid> SeedDeltasAsync(IEventStore store, int from, int to)
    {
        var events = new List<IEvent>(to - from + 1);
        for (var delta = from; delta <= to; delta++)
            events.Add(new SSnapshotAdded(delta));
        return SeedAsync(store, [.. events]);
    }

    private static List<int> Deltas(IReadOnlyList<IEvent> events)
    {
        var deltas = new List<int>(events.Count);
        foreach (var e in events)
            deltas.Add(((SSnapshotAdded)e).Delta);
        return deltas;
    }

    private static async Task StopAsync(IActorSystem system)
    {
        try
        {
            await system.StopAllAsync();
        }
        catch
        {
            // best effort in a finally
        }
    }

    // ── Cut semantics ───────────────────────────────────────────────────────────────────────────

    [Test, Timeout(30000)]
    public async Task Compact_AtSnapshot_CutsPrefix_AdvancesBase_ContinuesNumbering(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(0UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(5);

        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);

        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(3UL);
        var slice = await compacted.LoadSliceAsync(id);
        await Assert.That(slice).IsNotNull();
        await Assert.That(slice!.BaseVersion).IsEqualTo(3UL);
        await Assert.That(slice.EndVersion).IsEqualTo(5UL);
        await Assert.That(Deltas(slice.Events).SequenceEqual(new[] { 4, 5 })).IsTrue();

        var hot = await store.LoadAsync(id);
        await Assert.That(Deltas(hot).SequenceEqual(new[] { 4, 5 })).IsTrue();
        await Assert.That(await ((IEventLogReader)store).GetVersionAsync(id)).IsEqualTo(5UL);

        // Appending continues the ABSOLUTE numbering: the next event is version 6.
        await Assert.That(await store.AppendAsync(id, 5, [new SSnapshotAdded(6)])).IsEqualTo(6UL);
        var after = await compacted.LoadSliceAsync(id);
        await Assert.That(after).IsNotNull();
        await Assert.That(after!.BaseVersion).IsEqualTo(3UL);
        await Assert.That(after.EndVersion).IsEqualTo(6UL);
        await Assert.That(Deltas(after.Events).SequenceEqual(new[] { 4, 5, 6 })).IsTrue();
        await Assert
            .That(Deltas(await store.LoadAsync(id)).SequenceEqual(new[] { 4, 5, 6 }))
            .IsTrue();

        // A never-compacted stream reports base 0 and version == loaded count.
        var fresh = await SeedDeltasAsync(store, 1, 2);
        await Assert.That(await compacted.GetBaseVersionAsync(fresh)).IsEqualTo(0UL);
        await Assert.That((ulong)(await store.LoadAsync(fresh)).Count).IsEqualTo(2UL);
    }

    [Test, Timeout(30000)]
    public async Task Compact_WithoutSnapshot_ReturnsNoSnapshot_NothingMoved(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, _) = Create();
        var id = await SeedDeltasAsync(store, 1, 3);

        await Assert
            .That(await compacted.TryCompactAsync(id, 2))
            .IsEqualTo(CompactOutcome.NoSnapshot);
        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(0UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(3);
        await Assert.That(await ((IEventLogReader)store).GetVersionAsync(id)).IsEqualTo(3UL);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(0);

        // The stream is untouched and still appends at its absolute version.
        await Assert.That(await store.AppendAsync(id, 3, [new SSnapshotAdded(4)])).IsEqualTo(4UL);
    }

    [Test, Timeout(30000)]
    public async Task Compact_SnapshotVersionMismatch_ReturnsSnapshotMismatch_NothingMoved(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        await Assert
            .That(await compacted.TryCompactAsync(id, 4))
            .IsEqualTo(CompactOutcome.SnapshotMismatch);
        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(0UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(5);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(0);

        // A retry at the snapshot's own version succeeds.
        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);
    }

    [Test, Timeout(30000)]
    public async Task Compact_VersionOutOfRange_ReturnsVersionOutOfRange_AndZeroThrows(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(10, ProbePayload(0)));

        await Assert
            .That(await compacted.TryCompactAsync(id, 10))
            .IsEqualTo(CompactOutcome.VersionOutOfRange);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(5);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(0);

        await Assert
            .That(async () => await compacted.TryCompactAsync(id, 0))
            .Throws<ArgumentOutOfRangeException>();

        await Assert
            .That(await compacted.TryCompactAsync(Guid.NewGuid(), 1))
            .IsEqualTo(CompactOutcome.NotFound);
    }

    [Test, Timeout(30000)]
    public async Task Compact_Idempotent_SecondCallAlreadyCompacted_NoDuplicateSegment(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);
        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.AlreadyCompacted);
        await Assert
            .That(await compacted.TryCompactAsync(id, 2))
            .IsEqualTo(CompactOutcome.AlreadyCompacted);

        var segments = await compacted.ListSegmentsAsync(id);
        await Assert.That(segments.Count).IsEqualTo(1);
        await Assert.That(Deltas(await store.LoadAsync(id)).SequenceEqual(new[] { 4, 5 })).IsTrue();
        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(3UL);
    }

    [Test, Timeout(30000)]
    public async Task Compact_ConcurrentCalls_OneCompacts_RestAlreadyCompacted(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        var outcomes = await Task.WhenAll(
            compacted.TryCompactAsync(id, 3).AsTask(),
            compacted.TryCompactAsync(id, 3).AsTask()
        );

        await Assert.That(outcomes.Count(o => o == CompactOutcome.Compacted)).IsEqualTo(1);
        await Assert.That(outcomes.Count(o => o == CompactOutcome.AlreadyCompacted)).IsEqualTo(1);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(1);
        await Assert.That(Deltas(await store.LoadAsync(id)).SequenceEqual(new[] { 4, 5 })).IsTrue();
    }

    [Test, Timeout(60000)]
    public async Task Compact_ConcurrentWithAppend_Serialized_NoLostEventNoForkedVersion(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();

        for (var round = 0; round < 8; round++)
        {
            var id = await SeedDeltasAsync(store, 1, 5);
            await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

            var cutTask = compacted.TryCompactAsync(id, 3).AsTask();
            var appendTask = store.AppendAsync(id, 5, [new SSnapshotAdded(6)]).AsTask();
            await Task.WhenAll(cutTask, appendTask);

            await Assert.That(await cutTask).IsEqualTo(CompactOutcome.Compacted);
            await Assert.That(await appendTask).IsEqualTo(6UL);

            var slice = await compacted.LoadSliceAsync(id);
            await Assert.That(slice).IsNotNull();
            await Assert.That(slice!.BaseVersion).IsEqualTo(3UL);
            await Assert.That(slice.EndVersion).IsEqualTo(6UL);
            await Assert.That(Deltas(slice.Events).SequenceEqual(new[] { 4, 5, 6 })).IsTrue();

            var full = await compacted.LoadFullHistoryAsync(id);
            await Assert.That(full).IsNotNull();
            await Assert.That(full!.BaseVersion).IsEqualTo(0UL);
            await Assert.That(full.EndVersion).IsEqualTo(6UL);
            await Assert
                .That(Deltas(full.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5, 6 }))
                .IsTrue();
        }
    }

    [Test, Timeout(30000)]
    public async Task Compact_CreatesSegment_WithMetadata_OldEventsRetained_AndContinuityAcrossTwoCuts(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);

        var first = await compacted.ListSegmentsAsync(id);
        await Assert.That(first.Count).IsEqualTo(1);
        await Assert.That(first[0]).IsEqualTo(new StreamSegment(id, 1, 0, 3));

        var seg1 = await compacted.ReadSegmentAsync(id, 1);
        await Assert.That(seg1).IsNotNull();
        await Assert.That(Deltas(seg1!).SequenceEqual(new[] { 1, 2, 3 })).IsTrue();
        await Assert.That(await compacted.ReadSegmentAsync(id, 99)).IsNull();

        // Second cut above the current base: (3, 5].
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(5, ProbePayload(15)));
        await Assert
            .That(await compacted.TryCompactAsync(id, 5))
            .IsEqualTo(CompactOutcome.Compacted);

        var segments = await compacted.ListSegmentsAsync(id);
        await Assert.That(segments.Count).IsEqualTo(2);
        await Assert.That(segments[0]).IsEqualTo(new StreamSegment(id, 1, 0, 3));
        await Assert.That(segments[1]).IsEqualTo(new StreamSegment(id, 2, 3, 5));
        await Assert.That(segments[1].FromVersion).IsEqualTo(segments[0].ToVersion);

        var seg2 = await compacted.ReadSegmentAsync(id, 2);
        await Assert.That(seg2).IsNotNull();
        await Assert
            .That((ulong)seg2!.Count)
            .IsEqualTo(segments[1].ToVersion - segments[1].FromVersion);
        await Assert.That(Deltas(seg2).SequenceEqual(new[] { 4, 5 })).IsTrue();

        // The hot slice is empty above version 5, yet End/GetVersion stay absolute.
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(0);
        await Assert.That(await ((IEventLogReader)store).GetVersionAsync(id)).IsEqualTo(5UL);
    }

    [Test, Timeout(30000)]
    public async Task LoadFullHistory_AfterCompaction_EqualsOriginalHistory(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        var full = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(full).IsNotNull();
        await Assert.That(full!.BaseVersion).IsEqualTo(0UL);
        await Assert.That(full.EndVersion).IsEqualTo(5UL);
        await Assert.That(Deltas(full.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5 })).IsTrue();

        await store.AppendAsync(id, 5, [new SSnapshotAdded(6)]);
        var afterSix = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(afterSix).IsNotNull();
        await Assert.That(afterSix!.EndVersion).IsEqualTo(6UL);
        await Assert
            .That(Deltas(afterSix.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5, 6 }))
            .IsTrue();

        // The escape door does not depend on a snapshot existing.
        await RemoveSnapshotAsync(id);
        var withoutSnapshot = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(withoutSnapshot).IsNotNull();
        await Assert.That(withoutSnapshot!.EndVersion).IsEqualTo(6UL);
        await Assert
            .That(Deltas(withoutSnapshot.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5, 6 }))
            .IsTrue();
    }

    [Test, Timeout(30000)]
    public async Task LoadFullHistory_AfterRetentionDeletesOldest_ThrowsHistoryGap(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, reader, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(5, ProbePayload(15)));
        await compacted.TryCompactAsync(id, 5);

        await Assert.That(await compacted.TryDeleteSegmentAsync(id, 1)).IsTrue();

        await Assert
            .That(async () => await compacted.LoadFullHistoryAsync(id))
            .Throws<InvalidOperationException>();

        // The hot read ports keep working: the gap is a HISTORY fact, not a hot-slice failure.
        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(5UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(0);

        // The retained second segment is still readable.
        var second = await compacted.ReadSegmentAsync(id, 2);
        await Assert.That(second).IsNotNull();
        await Assert.That(Deltas(second!).SequenceEqual(new[] { 4, 5 })).IsTrue();
    }

    [Test, Timeout(30000)]
    public async Task DeleteSegment_OnlyOldestAllowed_MissingOrMiddleFalse_OldestRemovesEntryAndIsUnreadable(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 6);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(2, ProbePayload(3)));
        await compacted.TryCompactAsync(id, 2);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(4, ProbePayload(10)));
        await compacted.TryCompactAsync(id, 4);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(6, ProbePayload(21)));
        await compacted.TryCompactAsync(id, 6);

        var sliceBefore = await compacted.LoadSliceAsync(id);
        var snapshotBefore = await snapshots.LoadSnapshotAsync(id);
        await Assert.That(await compacted.TryDeleteSegmentAsync(id, 2)).IsFalse();
        await Assert.That(await compacted.TryDeleteSegmentAsync(id, 99)).IsFalse();
        await Assert.That(await compacted.TryDeleteSegmentAsync(id, 1)).IsTrue();

        var segments = await compacted.ListSegmentsAsync(id);
        await Assert.That(segments.Count).IsEqualTo(2);
        await Assert.That(segments[0]).IsEqualTo(new StreamSegment(id, 2, 2, 4));
        await Assert.That(segments[1]).IsEqualTo(new StreamSegment(id, 3, 4, 6));
        await Assert.That(segments[1].FromVersion).IsEqualTo(segments[0].ToVersion);
        await Assert.That(await compacted.ReadSegmentAsync(id, 1)).IsNull();

        var second = await compacted.ReadSegmentAsync(id, 2);
        await Assert.That(second).IsNotNull();
        await Assert.That(Deltas(second!).SequenceEqual(new[] { 3, 4 })).IsTrue();

        // The hot stream, its base and the snapshot are untouched by retention.
        var sliceAfter = await compacted.LoadSliceAsync(id);
        await Assert.That(sliceAfter!.BaseVersion).IsEqualTo(sliceBefore!.BaseVersion);
        await Assert.That(sliceAfter.EndVersion).IsEqualTo(sliceBefore.EndVersion);
        var snapshotAfter = await snapshots.LoadSnapshotAsync(id);
        await Assert.That(snapshotAfter).IsNotNull();
        await Assert.That(snapshotAfter!.Version).IsEqualTo(snapshotBefore!.Version);
        await Assert.That(snapshotAfter.Payload.SequenceEqual(snapshotBefore.Payload)).IsTrue();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(0);
    }

    // ── ActorSystem rebuilds ────────────────────────────────────────────────────────────────────

    [Test, Timeout(30000)]
    public async Task Rebuild_ThroughActorSystem_SnapshotPlusTail_DoesNotReplayArchived(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);
        await store.AppendAsync(id, 5, [new SSnapshotAdded(6)]);

        var system = CreateSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<CompactionProbeActor>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Sum).IsEqualTo(21);
            await Assert.That(rebuilt.Version).IsEqualTo(6UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(3);
        }
        finally
        {
            await StopAsync(system);
        }
    }

    [Test, Timeout(30000)]
    public async Task Rebuild_WhenSnapshotMissing_UsesArchivePlusHot(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);
        await store.AppendAsync(id, 5, [new SSnapshotAdded(6)]);
        await RemoveSnapshotAsync(id);

        var system = CreateSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<CompactionProbeActor>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Sum).IsEqualTo(21);
            await Assert.That(rebuilt.Version).IsEqualTo(6UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(6);
        }
        finally
        {
            await StopAsync(system);
        }
    }

    [Test, Timeout(30000)]
    public async Task Rebuild_WhenSnapshotOlderThanBase_UsesArchivePlusHot(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        // A snapshot BELOW the base covers only an archived prefix, so it must be refused and the
        // rebuild must escape to the full history — version 3 must not vanish.
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(2, ProbePayload(3)));

        var system = CreateSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<CompactionProbeActor>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Sum).IsEqualTo(15);
            await Assert.That(rebuilt.Version).IsEqualTo(5UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(5);
        }
        finally
        {
            await StopAsync(system);
        }
    }

    [Test, Timeout(30000)]
    public async Task Rebuild_WhenSnapshotCoversWholeStream_HotEmpty_Works_NotResurrectTerminal(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();

        // A non-terminal stream whose snapshot covers everything and whose hot slice is header-only.
        var nonTerminal = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(nonTerminal, new ActorSnapshot(5, ProbePayload(15)));
        await Assert
            .That(await compacted.TryCompactAsync(nonTerminal, 5))
            .IsEqualTo(CompactOutcome.Compacted);
        await Assert.That((await store.LoadAsync(nonTerminal)).Count).IsEqualTo(0);

        var system = CreateSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<CompactionProbeActor>(nonTerminal);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Sum).IsEqualTo(15);
            await Assert.That(rebuilt.Version).IsEqualTo(5UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(0);
        }
        finally
        {
            await StopAsync(system);
        }

        // A terminal stream whose snapshot covers the pre-terminal prefix: the terminal event stays
        // in the hot slice and the rebuild answers null, never a resurrected actor.
        var terminal = await SeedAsync(
            store,
            new SSnapshotAdded(1),
            new SSnapshotAdded(2),
            new SSnapshotEnded("done")
        );
        await snapshots.SaveSnapshotAsync(terminal, new ActorSnapshot(2, ProbePayload(3)));
        await Assert
            .That(await compacted.TryCompactAsync(terminal, 2))
            .IsEqualTo(CompactOutcome.Compacted);

        var system2 = CreateSystem(store);
        try
        {
            await Assert.That(await system2.GetAsync<CompactionProbeActor>(terminal)).IsNull();
        }
        finally
        {
            await StopAsync(system2);
        }
    }

    [Test, Timeout(30000)]
    public async Task Rebuild_CompactedNonTerminalStream_ThenTerminalAppend_RebuildNeverResurrects(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 3);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);
        await store.AppendAsync(id, 3, [new SSnapshotAdded(4)]);
        await store.AppendAsync(id, 4, [new SSnapshotAdded(5)]);
        await store.AppendAsync(id, 5, [new SSnapshotEnded("done")]);

        var system = CreateSystem(store);
        try
        {
            await Assert.That(await system.GetAsync<CompactionProbeActor>(id)).IsNull();
        }
        finally
        {
            await StopAsync(system);
        }

        // The same refusal through the escape door (snapshot missing).
        await RemoveSnapshotAsync(id);
        var system2 = CreateSystem(store);
        try
        {
            await Assert.That(await system2.GetAsync<CompactionProbeActor>(id)).IsNull();
        }
        finally
        {
            await StopAsync(system2);
        }
    }

    [Test, Timeout(30000)]
    public async Task ReaderSemantics_AfterCompaction_EndAbsolute_LoadHotOnly_OpenFromBaseSkipsArchive(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, reader, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(5UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(2);

        // fromVersion is ABSOLUTE; a value at/below base skips the archived prefix.
        await using (var cursor = await reader.OpenAsync(id, 1))
        {
            await Assert.That(cursor.End).IsEqualTo(5UL);
            await Assert.That(await cursor.MoveNextAsync()).IsTrue();
            await Assert.That(cursor.CurrentVersion).IsEqualTo(4UL);
            var versions = new List<ulong> { cursor.CurrentVersion };
            while (await cursor.MoveNextAsync())
                versions.Add(cursor.CurrentVersion);
            await Assert.That(versions.SequenceEqual([4UL, 5UL])).IsTrue();
        }

        await using (var cursor = await reader.OpenAsync(id, 4))
        {
            await Assert.That(cursor.End).IsEqualTo(5UL);
            var versions = new List<ulong>();
            while (await cursor.MoveNextAsync())
                versions.Add(cursor.CurrentVersion);
            await Assert.That(versions.SequenceEqual([4UL, 5UL])).IsTrue();
        }

        await using (var cursor = await reader.OpenAsync(id, 6))
        {
            await Assert.That(cursor.End).IsEqualTo(5UL);
            await Assert.That(await cursor.MoveNextAsync()).IsFalse();
        }

        await Assert
            .That(async () => await reader.OpenAsync(id, 0))
            .Throws<ArgumentOutOfRangeException>();
    }

    [Test, Timeout(30000)]
    public async Task TailRangeSemantics_AfterCompaction_EndAbsolute_HotSliceOnly(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, tail, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        var whole = await tail.ReadTailAsync(id, 100);
        await Assert.That(whole).IsNotNull();
        await Assert.That(whole!.End).IsEqualTo(5UL);
        await Assert.That(Deltas(whole.Events).SequenceEqual(new[] { 4, 5 })).IsTrue();

        var one = await tail.ReadTailAsync(id, 1);
        await Assert.That(one).IsNotNull();
        await Assert.That(one!.End).IsEqualTo(5UL);
        await Assert.That(Deltas(one.Events).SequenceEqual(new[] { 5 })).IsTrue();

        var range = await tail.ReadRangeAsync(id, 4, 5);
        await Assert.That(range).IsNotNull();
        await Assert.That(range!.End).IsEqualTo(5UL);
        await Assert.That(Deltas(range.Events).SequenceEqual(new[] { 4, 5 })).IsTrue();

        // A range inside the archived prefix is EMPTY (hot-only), never an error.
        var archivedRange = await tail.ReadRangeAsync(id, 1, 3);
        await Assert.That(archivedRange).IsNotNull();
        await Assert.That(archivedRange!.End).IsEqualTo(5UL);
        await Assert.That(archivedRange.Events.Count).IsEqualTo(0);

        await Assert
            .That(async () => await tail.ReadRangeAsync(id, 0, 5))
            .Throws<ArgumentOutOfRangeException>();

        // Header-only hot slice after cutting the whole stream.
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(5, ProbePayload(15)));
        await compacted.TryCompactAsync(id, 5);
        var empty = await tail.ReadTailAsync(id, 100);
        await Assert.That(empty).IsNotNull();
        await Assert.That(empty!.End).IsEqualTo(5UL);
        await Assert.That(empty.Events.Count).IsEqualTo(0);
        var afterCutRange = await tail.ReadRangeAsync(id, 4, 5);
        await Assert.That(afterCutRange).IsNotNull();
        await Assert.That(afterCutRange!.End).IsEqualTo(5UL);
        await Assert.That(afterCutRange.Events.Count).IsEqualTo(0);
    }

    [Test, Timeout(30000)]
    public async Task Snapshot_RemainsLoadable_AndLaterSnapshotAboveBaseWorks(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        var snapshot = await snapshots.LoadSnapshotAsync(id);
        await Assert.That(snapshot).IsNotNull();
        await Assert.That(snapshot!.Version).IsEqualTo(3UL);
        await Assert.That(snapshot.Payload.SequenceEqual(ProbePayload(6))).IsTrue();

        // A snapshot ABOVE the base is legal and accelerated recovery uses it plus the tail.
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(4, ProbePayload(10)));
        var later = await snapshots.LoadSnapshotAsync(id);
        await Assert.That(later).IsNotNull();
        await Assert.That(later!.Version).IsEqualTo(4UL);
        await Assert.That(later.Payload.SequenceEqual(ProbePayload(10))).IsTrue();

        var system = CreateSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<CompactionProbeActor>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Sum).IsEqualTo(15);
            await Assert.That(rebuilt.Version).IsEqualTo(5UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(1);
        }
        finally
        {
            await StopAsync(system);
        }
    }

    [Test, Timeout(30000)]
    public async Task PeekFirst_AndEnumeration_AfterCompaction_KeepLogicalKind(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, _, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        var enumerator = (IEventStoreEnumerator)store;
        await Assert
            .That(await enumerator.ListAggregateIdsAsync(nameof(SSnapshotAdded)))
            .Contains(id);

        // Version 1 is retained in the first segment: PeekFirst still answers the logical first event.
        var first = await store.PeekFirstAsync(id);
        await Assert.That(first as SSnapshotAdded).IsEqualTo(new SSnapshotAdded(1));

        // Archive boundary on the same compacted stream (stores that also declare archiving).
        if (store is IArchivedStreamStore archived)
        {
            await Assert
                .That(await archived.TryArchiveAsync(id))
                .IsEqualTo(ArchiveOutcome.Archived);
            await Assert
                .That(await archived.ListArchivedAsync(nameof(SSnapshotAdded)))
                .Contains(id);
            await Assert
                .That(await compacted.TryCompactAsync(id, 4))
                .IsEqualTo(CompactOutcome.NotFound);

            await Assert.That(await archived.TryRestoreAsync(id)).IsTrue();
            await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(3UL);
            var restoredFirst = await store.PeekFirstAsync(id);
            await Assert.That(restoredFirst as SSnapshotAdded).IsEqualTo(new SSnapshotAdded(1));
            var full = await compacted.LoadFullHistoryAsync(id);
            await Assert.That(full).IsNotNull();
            await Assert.That(Deltas(full!.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5 })).IsTrue();
        }

        // Retention deletes version 1's segment: PeekFirst falls back to the hot slice's first event,
        // and enumeration still knows the kind from the header.
        await Assert.That(await compacted.TryDeleteSegmentAsync(id, 1)).IsTrue();
        var noLongerFirst = await store.PeekFirstAsync(id);
        await Assert.That(noLongerFirst as SSnapshotAdded).IsEqualTo(new SSnapshotAdded(4));
        await Assert
            .That(await enumerator.ListAggregateIdsAsync(nameof(SSnapshotAdded)))
            .Contains(id);
    }

    [Test, Timeout(30000)]
    public async Task CrashWindow_SnapshotDurableNotCut_StateUnchanged(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, reader, tail, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        // Snapshot durable, no cut: the stream is completely unchanged.
        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(0UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(5);
        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(5UL);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(0);
        var tailBefore = await tail.ReadTailAsync(id, 100);
        await Assert.That(tailBefore!.End).IsEqualTo(5UL);
        await Assert.That(tailBefore.Events.Count).IsEqualTo(5);

        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(2);
    }

    [Test, Timeout(30000)]
    public async Task CrashWindow_AfterSegmentBeforeCut_NoLoss_NextCompactRecovers(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, reader, _, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        await ArrangeSegmentOrphanAsync(id, 3);

        // The orphan is invisible: hot stream, base, read ports and history are intact.
        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(0UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(5);
        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(5UL);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(0);
        var full = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(full).IsNotNull();
        await Assert.That(Deltas(full!.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5 })).IsTrue();

        var system = CreateSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<CompactionProbeActor>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Sum).IsEqualTo(15);
            await Assert.That(rebuilt.Version).IsEqualTo(5UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(2);
        }
        finally
        {
            await StopAsync(system);
        }

        // The next cut adopts the orphan without duplicating events.
        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);
        var segments = await compacted.ListSegmentsAsync(id);
        await Assert.That(segments.Count).IsEqualTo(1);
        await Assert.That(segments[0]).IsEqualTo(new StreamSegment(id, 1, 0, 3));
        var segment = await compacted.ReadSegmentAsync(id, 1);
        await Assert.That(segment).IsNotNull();
        await Assert.That(Deltas(segment!).SequenceEqual(new[] { 1, 2, 3 })).IsTrue();

        await Assert.That(Deltas(await store.LoadAsync(id)).SequenceEqual(new[] { 4, 5 })).IsTrue();
        var fullAfter = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(fullAfter).IsNotNull();
        await Assert
            .That(Deltas(fullAfter!.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5 }))
            .IsTrue();
    }

    [Test, Timeout(30000)]
    public async Task CrashWindow_ManifestAheadOfHot_ReadsCorrect_NextCompactSelfHeals(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, reader, tail, snapshots) = Create();
        var id = await SeedDeltasAsync(store, 1, 5);
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        await ArrangeManifestAheadOfHotAsync(id, 3);

        // The header is the HOT authority: the stream still reads as the old full slice.
        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(5UL);
        await Assert
            .That(Deltas(await store.LoadAsync(id)).SequenceEqual(new[] { 1, 2, 3, 4, 5 }))
            .IsTrue();
        var full = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(full).IsNotNull();
        await Assert.That(full!.EndVersion).IsEqualTo(5UL);
        await Assert.That(Deltas(full.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5 })).IsTrue();

        var system = CreateSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<CompactionProbeActor>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Sum).IsEqualTo(15);
            await Assert.That(rebuilt.Version).IsEqualTo(5UL);
        }
        finally
        {
            await StopAsync(system);
        }

        // The next cut at the same version SELF-HEALS the hot rewrite, then answers AlreadyCompacted.
        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.AlreadyCompacted);
        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(3UL);
        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(5UL);
        await Assert.That(Deltas(await store.LoadAsync(id)).SequenceEqual(new[] { 4, 5 })).IsTrue();
        var tailAfter = await tail.ReadTailAsync(id, 100);
        await Assert.That(tailAfter).IsNotNull();
        await Assert.That(tailAfter!.End).IsEqualTo(5UL);
        await Assert.That(Deltas(tailAfter.Events).SequenceEqual(new[] { 4, 5 })).IsTrue();
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(1);
        var healedFull = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(healedFull).IsNotNull();
        await Assert
            .That(Deltas(healedFull!.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5 }))
            .IsTrue();

        // A larger cut after healing produces the next contiguous segment.
        await snapshots.SaveSnapshotAsync(id, new ActorSnapshot(5, ProbePayload(15)));
        await Assert
            .That(await compacted.TryCompactAsync(id, 5))
            .IsEqualTo(CompactOutcome.Compacted);
        var segments = await compacted.ListSegmentsAsync(id);
        await Assert.That(segments.Count).IsEqualTo(2);
        await Assert.That(segments[1].FromVersion).IsEqualTo(segments[0].ToVersion);
        await Assert.That(segments[1]).IsEqualTo(new StreamSegment(id, 2, 3, 5));
        var finalFull = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(finalFull).IsNotNull();
        await Assert
            .That(Deltas(finalFull!.Events).SequenceEqual(new[] { 1, 2, 3, 4, 5 }))
            .IsTrue();
    }

    [Test, Timeout(30000)]
    public async Task UncompactedStore_HasEmptyBaseAndZeroSegments_AndBehavesAsBefore(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var (store, compacted, reader, tail, _) = Create();
        var id = await SeedDeltasAsync(store, 1, 3);

        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(0UL);
        var slice = await compacted.LoadSliceAsync(id);
        await Assert.That(slice).IsNotNull();
        await Assert.That(slice!.BaseVersion).IsEqualTo(0UL);
        await Assert.That(slice.EndVersion).IsEqualTo(3UL);
        await Assert.That(slice.Events.Count).IsEqualTo((await store.LoadAsync(id)).Count);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(0);
        await Assert.That(await compacted.ReadSegmentAsync(id, 1)).IsNull();
        await Assert.That(await compacted.TryDeleteSegmentAsync(id, 1)).IsFalse();

        var full = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(full).IsNotNull();
        await Assert.That(full!.BaseVersion).IsEqualTo(0UL);
        await Assert.That(full.EndVersion).IsEqualTo(3UL);
        await Assert.That(Deltas(full.Events).SequenceEqual(new[] { 1, 2, 3 })).IsTrue();

        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(3UL);
        var wholeTail = await tail.ReadTailAsync(id, 100);
        await Assert.That(wholeTail!.End).IsEqualTo(3UL);
        await Assert.That(wholeTail.Events.Count).IsEqualTo(3);

        // An id that never existed answers the absent stream shape, never an error.
        var missing = Guid.NewGuid();
        await Assert.That(await compacted.GetBaseVersionAsync(missing)).IsEqualTo(0UL);
        await Assert.That(await compacted.LoadSliceAsync(missing)).IsNull();
        await Assert.That(await compacted.LoadFullHistoryAsync(missing)).IsNull();
        await Assert.That((await compacted.ListSegmentsAsync(missing)).Count).IsEqualTo(0);
    }
}

/// <summary>
/// The aggregate every compaction conformance suite rebuilds through the runtime: it folds the sum of
/// <see cref="SSnapshotAdded"/> deltas and counts the <see cref="Mutate"/> calls a rebuild paid, so a
/// test can tell "snapshot plus tail" from "full replay" without timing anything.
/// </summary>
public sealed class CompactionProbeActor : EventSourcedActor
{
    private int _sum;

    public CompactionProbeActor() { }

    public CompactionProbeActor(ICommand command)
        : base(command) { }

    public int Sum => _sum;

    public int MutateCalls { get; private set; }

    protected override ValueTask<object?> OnMessageAsync(ICommand command) => default;

    protected override void Mutate(IEvent @event)
    {
        MutateCalls++;
        if (@event is SSnapshotAdded added)
            _sum += added.Delta;
    }

    protected override byte[]? TakeSnapshot() => BitConverter.GetBytes(_sum);

    protected override void RestoreSnapshot(ulong version, ReadOnlySpan<byte> payload)
    {
        _ = version;
        _sum = BitConverter.ToInt32(payload);
    }
}

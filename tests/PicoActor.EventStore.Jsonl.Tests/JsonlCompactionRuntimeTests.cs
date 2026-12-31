namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// Compaction at runtime: the <see cref="ActorSystem"/> rebuild paths (`RebuildFromReaderAsync` and
/// the escape through `LoadFullHistoryAsync`) over the JSONL store, driven through the real
/// <see cref="ProbeCounter"/> aggregate so the state, the version and the number of replayed events
/// are observed instead of inferred.
/// </summary>
public sealed class JsonlCompactionRuntimeTests
{
    private static byte[] ProbePayload(int value)
    {
        var payload = new byte[5];
        payload[0] = 0x51;
        BitConverter.TryWriteBytes(payload.AsSpan(1), value);
        return payload;
    }

    private static async Task<Guid> SeedDeltasAsync(IEventStore store, int from, int to)
    {
        var events = new List<IEvent>(to - from + 1);
        for (var delta = from; delta <= to; delta++)
            events.Add(new SSnapshotAdded(delta));
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, [.. events]);
        return id;
    }

    private static ActorSystem NewSystem(IEventStore store, TimeSpan? idleTimeout = null)
    {
        var system = new ActorSystem(
            new ActorSystemOptions
            {
                EventStore = store,
                SnapshotEveryNEvents = null,
                IdleTimeout = idleTimeout,
                IdleSweepInterval = TimeSpan.FromHours(1),
            }
        );
        system.Register<ProbeCounter>(
            command => new ProbeCounter((ProbeCreate)command),
            () => new ProbeCounter()
        );
        return system;
    }

    private static string SnapshotPath(string root, Guid id) =>
        Path.Combine(root + "-snapshots", id.ToString("D") + ".snap");

    [Test, Timeout(30000)]
    public async Task Rebuild_AfterCut_OnlyTailReplayed_MatchesUncompactedFullReplay(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 6);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);

        var system = NewSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<ProbeCounter>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Value).IsEqualTo(21);
            await Assert.That(rebuilt.Version).IsEqualTo(6UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(3);
        }
        finally
        {
            await system.StopAllAsync();
        }

        // The same state through an UNCOMPACTED stream is a full replay: the state must agree.
        var uncompactedId = await SeedDeltasAsync(store, 1, 6);
        var system2 = NewSystem(store);
        try
        {
            var full = await system2.GetAsync<ProbeCounter>(uncompactedId);
            await Assert.That(full).IsNotNull();
            await Assert.That(full!.Value).IsEqualTo(21);
            await Assert.That(full.Version).IsEqualTo(6UL);
            await Assert.That(full.MutateCalls).IsEqualTo(6);
        }
        finally
        {
            await system2.StopAllAsync();
        }
    }

    [Test, Timeout(30000)]
    public async Task SnapshotDeleted_EscapesToFullHistory(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 6);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);
        File.Delete(SnapshotPath(temp.Root, id));

        var system = NewSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<ProbeCounter>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Value).IsEqualTo(21);
            await Assert.That(rebuilt.Version).IsEqualTo(6UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(6);
        }
        finally
        {
            await system.StopAllAsync();
        }
    }

    [Test, Timeout(30000)]
    public async Task SnapshotOlderThanBase_EscapesToFullHistory(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 6);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        // A snapshot BELOW the base describes only archived versions: it must not be trusted.
        await store.SaveSnapshotAsync(id, new ActorSnapshot(2, ProbePayload(3)));

        var system = NewSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<ProbeCounter>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Value).IsEqualTo(21);
            await Assert.That(rebuilt.Version).IsEqualTo(6UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(6);
        }
        finally
        {
            await system.StopAllAsync();
        }
    }

    [Test, Timeout(30000)]
    public async Task SnapshotAheadOfStream_Rollback_EscapesToFullHistory(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 5);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        // A snapshot past the end of the stream is a rollback shape.
        await store.SaveSnapshotAsync(id, new ActorSnapshot(99, ProbePayload(999)));

        var system = NewSystem(store);
        try
        {
            var rebuilt = await system.GetAsync<ProbeCounter>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Value).IsEqualTo(15);
            await Assert.That(rebuilt.Version).IsEqualTo(5UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(5);
        }
        finally
        {
            await system.StopAllAsync();
        }
    }

    [Test, Timeout(30000)]
    public async Task HistoryGap_GetAsyncThrowsInvalidOperationException(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 5);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(2, ProbePayload(3)));
        await compacted.TryCompactAsync(id, 2);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(4, ProbePayload(10)));
        await compacted.TryCompactAsync(id, 4);

        // Retention deletes the prefix segment, then the snapshot disappears: the history to version 1
        // is genuinely gone, so the rebuild must FAIL — never return null or a wrong state.
        await Assert.That(await compacted.TryDeleteSegmentAsync(id, 1)).IsTrue();
        File.Delete(SnapshotPath(temp.Root, id));

        var system = NewSystem(store);
        try
        {
            await Assert
                .That(async () => await system.GetAsync<ProbeCounter>(id))
                .Throws<InvalidOperationException>();
        }
        finally
        {
            await system.StopAllAsync();
        }
    }

    [Test, Timeout(60000)]
    public async Task ConcurrentGetAsyncAndTryCompact_KeepsStateConsistent(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 5);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));

        var system = NewSystem(store);
        try
        {
            var cutTask = Task.Run(async () =>
            {
                for (var round = 0; round < 20; round++)
                {
                    var outcome = await compacted.TryCompactAsync(id, 3);
                    if (
                        outcome is not (CompactOutcome.Compacted or CompactOutcome.AlreadyCompacted)
                    )
                        throw new InvalidOperationException($"unexpected outcome {outcome}");
                }
            });

            var rebuildTask = Task.Run(async () =>
            {
                for (var round = 0; round < 10; round++)
                {
                    var actor = await system.GetAsync<ProbeCounter>(id);
                    if (actor is null || actor.Value != 15 || actor.Version != 5UL)
                        throw new InvalidOperationException("wrong rebuilt state");
                    var value = await system.AskAsync<object?>(id, new ProbeGet());
                    if (value is not int asked || asked != 15)
                        throw new InvalidOperationException($"wrong live value {value}");

                    await system.StopAsync(id);
                }
            });

            await Task.WhenAll(cutTask, rebuildTask);
        }
        finally
        {
            await system.StopAllAsync();
        }

        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(3UL);
        var slice = await compacted.LoadSliceAsync(id);
        await Assert.That(slice).IsNotNull();
        await Assert.That(slice!.BaseVersion).IsEqualTo(3UL);
        await Assert.That(slice.EndVersion).IsEqualTo(5UL);
        var full = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(full).IsNotNull();
        await Assert.That(full!.EndVersion).IsEqualTo(5UL);
        await Assert.That(full.Events.Count).IsEqualTo(5);
    }

    [Test, Timeout(60000)]
    public async Task PassivationReactivation_WithCompaction_RebuildsSnapshotPlusTail(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 6);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbePayload(6)));
        await compacted.TryCompactAsync(id, 3);

        var system = NewSystem(store, TimeSpan.FromMilliseconds(1));
        try
        {
            var first = await system.GetAsync<ProbeCounter>(id);
            await Assert.That(first).IsNotNull();
            await Assert.That(first!.Value).IsEqualTo(21);
            await Assert.That(first.Version).IsEqualTo(6UL);
            await Assert.That(first.MutateCalls).IsEqualTo(3);

            var baseline = system.PassivatedCount;
            var deadline = DateTime.UtcNow.AddSeconds(3);
            while (system.PassivatedCount <= baseline && DateTime.UtcNow < deadline)
            {
                await system.SweepIdleActorsAsync();
                await Task.Delay(10);
            }

            await Assert.That(system.PassivatedCount).IsGreaterThan(baseline);

            var reactivated = await system.GetAsync<ProbeCounter>(id);
            await Assert.That(reactivated).IsNotNull();
            await Assert.That(reactivated!.Value).IsEqualTo(21);
            await Assert.That(reactivated.Version).IsEqualTo(6UL);
            await Assert.That(reactivated.MutateCalls).IsEqualTo(3);
        }
        finally
        {
            await system.StopAllAsync();
        }
    }
}

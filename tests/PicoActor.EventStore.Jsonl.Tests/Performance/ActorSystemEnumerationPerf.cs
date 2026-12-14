namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// The two BOOT paths that ride on the IdOnly enumeration — <see cref="ActorSystem.FindAggregateIds"/> and
/// <see cref="ActorSystem.ResumeInterruptedSagasAsync{TSaga}"/> — measured end to end, next to the store
/// call they are built on.
/// <para>
/// The reason they are measured separately from <see cref="StorePathPerf"/> is that they pay the
/// enumeration's peek TWICE: they list the ids, then peek every id again to get the very event the
/// enumeration just read (audit C1). So the interesting column is neither the time nor the bytes but
/// <c>opens/stream</c>: the store call opens 1 per stream, and each of these opens 2. That ratio is a
/// count, not a duration, so it does not care how busy the machine is.
/// </para>
/// <para>
/// A later lane may collapse the second peek; until then this benchmark is the tape measure for it. Run it
/// on an idle machine, one process at a time:
/// </para>
/// <code>
/// dotnet run --project tests/PicoActor.EventStore.Jsonl.Tests -c Release -p:PublishAot=false -- \
///   --treenode-filter "/*/*/ActorSystemEnumerationPerf/*" --output Detailed
/// </code>
/// </summary>
[NotInParallel]
public sealed class ActorSystemEnumerationPerf
{
    private const int Warmups = 1;
    private const int Samples = 5;

    [Test, Explicit, Category("Performance"), Timeout(1_800_000)]
    public async Task Boot_EnumerateAndPeek(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;

        foreach (var streams in (int[])[1_000, 4_600])
        {
            using var root = new TempRoot();
            await SeedStreamsAsync(root.Root, streams);

            var store = new JsonlEventStore<ConformanceEvent>(root.Root);
            var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
            system.Register<PerfSaga>(_ => new PerfSaga(), () => new PerfSaga());

            Console.WriteLine(
                $"══ {streams:N0} IdOnly streams — list, then peek every id, then peek it AGAIN ══"
            );

            await Report(
                "store  ListAggregateIdsAsync        ",
                store,
                streams,
                async () => _ = await store.ListAggregateIdsAsync(nameof(SSnapshotAdded))
            );

            await Report(
                "system FindAggregateIds(_ => true)  ",
                store,
                streams,
                async () =>
                    _ = await system.FindAggregateIds(nameof(SSnapshotAdded), static _ => true)
            );

            // A predicate that rejects everything: the enumeration and BOTH peeks run, no saga is rebuilt.
            // That is the load-free half of a boot — the half this lane can change — and keeping the
            // rebuild out of it is what makes the two boots comparable across rounds.
            await Report(
                "system ResumeInterrupted(_ => false)",
                store,
                streams,
                async () =>
                    _ = await system.ResumeInterruptedSagasAsync<PerfSaga>(
                        nameof(SSnapshotAdded),
                        static _ => false
                    )
            );

            await system.StopAllAsync();
            Console.WriteLine();
        }
    }

    /// <summary>
    /// One row: median time and bytes per STREAM (so two directory sizes are comparable), plus the exact
    /// number of read handles one call opened per stream — the count the duration is trying to explain.
    /// </summary>
    private static async Task Report(
        string label,
        JsonlEventStore<ConformanceEvent> store,
        int streams,
        Func<Task> operation
    )
    {
        for (var i = 0; i < Warmups; i++)
            await operation();

        var samples = new double[Samples];
        long allocated = 0;

        for (var sample = 0; sample < Samples; sample++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            var before = GC.GetTotalAllocatedBytes(precise: true);
            var openedBefore = store.FilesOpened;
            var stopwatch = Stopwatch.StartNew();
            await operation();
            stopwatch.Stop();
            _ = openedBefore;

            allocated = Math.Max(
                allocated,
                (GC.GetTotalAllocatedBytes(precise: true) - before) / streams
            );
            samples[sample] = stopwatch.Elapsed.TotalMicroseconds / streams;
        }

        Array.Sort(samples);

        var opened = store.FilesOpened;
        await operation();
        var opensPerStream = (double)(store.FilesOpened - opened) / streams;
        _ = opened;

        Console.WriteLine(
            $"{label}: {samples[Samples / 2]:F1} µs/stream "
                + $"[{samples[0]:F1} – {samples[^1]:F1}], "
                + $"{allocated:N0} B/stream, {opensPerStream:F2} opens/stream"
        );
    }

    /// <summary>One event per stream, through the store itself (IdOnly, the default layout).</summary>
    private static async Task SeedStreamsAsync(string root, int count)
    {
        var store = new JsonlEventStore<ConformanceEvent>(root);
        for (var i = 0; i < count; i++)
            await store.AppendAsync(
                new Guid(10_000 + i, 0x5EED, 0, 1, 2, 3, 4, 5, 6, 7, 8),
                0,
                [new SSnapshotAdded(i)]
            );
    }

    /// <summary>The saga type is only needed to NAME the generic; no saga is rebuilt in these arms.</summary>
    private sealed class PerfSaga : SagaActor
    {
        protected override ValueTask<object?> OnMessageAsync(ICommand command) =>
            new((object?)null);

        protected override void Mutate(IEvent @event) { }

        protected override ValueTask ResumeAsync() => ValueTask.CompletedTask;
    }
}

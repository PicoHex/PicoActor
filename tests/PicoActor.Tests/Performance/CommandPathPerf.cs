namespace PicoActor.Tests;

/// <summary>
/// What one command costs between the system and an actor's loop, and what the in-memory event store
/// costs beside it — the "no file system, no wire" floor every other path in this repository is compared
/// against.
/// <para>
/// The numbers that survive on a busy box are the ALLOCATION counts: they are exact, they repeat
/// byte-for-byte between runs, and they say how much work one command genuinely creates. The microseconds
/// are reported with their min/max and are read as a band, never as a figure — this machine moves a
/// repeated median by more than the difference a micro-optimisation can buy.
/// </para>
/// </summary>
[NotInParallel]
public sealed class CommandPathPerf
{
    private const int Samples = 5;
    private const int Warmups = 1;

    [Test, Explicit, Category("Performance"), Timeout(600_000)]
    public async Task Mailbox_SendAskAndARawCompletion(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        Console.WriteLine("══ One command through the mailbox ══");
        Console.WriteLine(
            "runtime: dynamic code compiled="
                + $"{System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeCompiled}, supported="
                + $"{System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeSupported}, cpus="
                + $"{Environment.ProcessorCount}"
        );

        var system = new ActorSystem(
            new ActorSystemOptions { EventStore = new InMemoryEventStore() }
        );
        system.Register<ProbeActor>(_ => new ProbeActor(new ProbeCreate()));
        var actor = await system.CreateAsync<ProbeActor>(new ProbeCreate());

        var send = await MeasureAsync(
            () =>
            {
                system.Send(actor.Id, new ProbeIncrement());
                return Task.CompletedTask;
            },
            2_000
        );
        Report("Send (fire and forget)", send);

        var ask = await MeasureAsync(
            async () => _ = await system.AskAsync<int>(actor.Id, new ProbeRead()),
            500
        );
        Report("AskAsync<int> round trip", ask);

        // The control arm: the SAME TaskCompletionSource + await hand-off with no mailbox, no actor and
        // no dispatch — so the box's own thread-hop price is a difference rather than an assumption.
        var completion = await MeasureAsync(
            async () =>
            {
                var tcs = new TaskCompletionSource<object?>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _ = Task.Run(() => tcs.TrySetResult(1));
                _ = await tcs.Task;
            },
            500
        );
        Report("raw TaskCompletionSource round trip (control)", completion);

        var inMemory = new InMemoryEventStore();
        var version = await inMemory.AppendAsync(actor.Id, 0, [new ProbeEvent(0)]);
        var append = await MeasureAsync(
            async () =>
                version = await inMemory.AppendAsync(actor.Id, version, [new ProbeEvent(1)]),
            2_000
        );
        Report("InMemoryEventStore.AppendAsync (1 event)", append);

        var load = await MeasureAsync(async () => _ = await inMemory.LoadAsync(actor.Id), 2_000);
        Report("InMemoryEventStore.LoadAsync", load);

        await system.StopAllAsync();
    }

    // ── Measurement ───────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Warm-up, then <see cref="Samples"/> timed samples of <paramref name="iterations"/> calls each.
    /// Reported as median (min, max) plus process-wide bytes per call: see the type's summary for why the
    /// band travels with the median.
    /// </summary>
    private static async Task<Measurement> MeasureAsync(Func<Task> operation, int iterations)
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
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            for (var i = 0; i < iterations; i++)
                await operation();
            stopwatch.Stop();

            allocated = Math.Max(
                allocated,
                (GC.GetTotalAllocatedBytes(precise: true) - before) / Math.Max(1, iterations)
            );
            samples[sample] = stopwatch.Elapsed.TotalMicroseconds / Math.Max(1, iterations);
        }

        Array.Sort(samples);
        return new Measurement(samples[Samples / 2], samples[0], samples[^1], allocated);
    }

    private readonly record struct Measurement(
        double MedianUs,
        double MinUs,
        double MaxUs,
        long BytesPerOp
    );

    private static void Report(string label, Measurement measurement) =>
        Console.WriteLine(
            $"{label}: {measurement.MedianUs:F2} µs (min {measurement.MinUs:F2}, "
                + $"max {measurement.MaxUs:F2}), {measurement.BytesPerOp:N0} B/op"
        );
}

internal sealed record ProbeCreate : ICommand;

internal sealed record ProbeIncrement : ICommand;

internal sealed record ProbeRead : ICommand;

internal sealed record ProbeEvent(int Delta) : IDomainEvent;

/// <summary>A loop that does nothing but account for its commands: the mailbox's own cost.</summary>
internal sealed class ProbeActor : Actor
{
    private int _count;

    public ProbeActor(ProbeCreate command)
        : base(command) { }

    protected override ValueTask<object?> OnMessageAsync(ICommand command)
    {
        if (command is ProbeIncrement)
            _count++;

        return new ValueTask<object?>(_count);
    }
}

using System.Diagnostics;
using PicoActor.Abs;
using PicoDI;
using PicoDI.Abs;
using PicoMediator.Abs;
using PicoMediator.DI;

namespace PicoActor.Perf;

/// <summary>
/// The shared measurement harness of the envelope-dispatch benchmark
/// (<c>docs/perf/dispatch-o1.md</c>). It is COMPILED INTO each <c>Perf.N*</c> project through
/// a <c>&lt;Compile Include&gt;</c> link, so the four projects measure with byte-identical
/// code and differ only in the schema they declare (1 / 8 / 32 / 64 subscribed event types).
/// <para>
/// One project per N is not a convenience: PicoActor.Gen emits its registrations per ASSEMBLY,
/// so the fan-out width is a property of the assembly. Four assemblies => four real generated
/// files => no hand-built mirror of the emitted shape (the mistake that made a previous
/// optimisation look like a win, <c>picohex-perf</c> section 2.2).
/// </para>
/// <para>
/// The arms are the REAL call path, not a simulation of it: <c>publish_*</c> goes through
/// <see cref="IPublisher.Publish{TEvent}"/> exactly as <c>MediatorDomainEventPublisher</c>
/// does, and <c>dispatch_*</c> is the fan-out <c>PicoMediator</c> performs itself
/// (<see cref="ISvcScope.TryGetServices"/> then one <c>Handle</c> per resolved transport
/// subscriber) - the only part of a publish this lane changes.
/// </para>
/// </summary>
internal static class PerfProgram
{
    /// <summary>Iterations per timed run.</summary>
    private const int Iterations = 100_000;

    /// <summary>Timed runs per arm; the reported figure is their median.</summary>
    private const int Runs = 5;

    /// <summary>Untimed iterations before the first timed run.</summary>
    private const int Warmup = 20_000;

    private static readonly Type TransportType = typeof(ISubscriber<DomainEventEnvelope>);

    private static async Task<int> Main()
    {
        var n = PerfSchema.SubscribedEventCount;
        var actorId = Guid.CreateVersion7();

        // The real container, built the way a host builds it: the generated configurator is
        // applied by Build() (deferred group), so nothing here mirrors a registration.
        await using var container = new SvcContainer();
        container.AddPicoMediator();
        container.Register(
            typeof(ICommandSender),
            static _ => new NoopCommandSender(),
            SvcLifetime.Singleton
        );
        container.Build();

        await using var scope = container.CreateScope();
        var publisher = (IPublisher)scope.GetService(typeof(IMediator));

        var hit = PerfSchema.HitEnvelope(actorId);
        var miss = PerfSchema.MissEnvelope(actorId);

        // Which transport subscribers the container actually holds - the number the old shape
        // made equal to the event-type count and the new shape makes 1. Printed, not asserted:
        // a benchmark that silently measured nothing is worse than a slow one.
        var dispatchCount = scope.TryGetServices(TransportType, out var all) ? all!.Count : 0;

        Console.WriteLine(
            $"# schema N={n} transportSubscribers={dispatchCount} "
                + $"iterations={Iterations} runs={Runs} warmup={Warmup} "
                + $"cores={Environment.ProcessorCount}"
        );
        // Machine-load probe: a fixed integer workload, so a loaded box shows up as a slow
        // calibration number instead of a slow "improvement". Same process, same window.
        Console.WriteLine($"{{\"n\":{n},\"arm\":\"calibration\",\"median_ns\":{Calibrate():F1}}}");

        await Report(Measure(n, "publish_hit", c => publisher.Publish(hit, c)));
        await Report(Measure(n, "publish_miss", c => publisher.Publish(miss, c)));
        await Report(Measure(n, "dispatch_hit", c => DispatchAsync(scope, hit, c)));

        return 0;
    }

    /// <summary>
    /// The fan-out half of a publish: resolve every <see cref="ISubscriber{T}"/> of
    /// <see cref="DomainEventEnvelope"/> and hand it the transport envelope. This is what
    /// <c>PicoMediator</c> does between its own overhead and the bridges.
    /// </summary>
    private static async ValueTask DispatchAsync(
        ISvcScope scope,
        DomainEventEnvelope envelope,
        CancellationToken ct
    )
    {
        if (!scope.TryGetServices(TransportType, out var raw))
            return;

        foreach (var subscriber in raw!)
            await ((ISubscriber<DomainEventEnvelope>)subscriber).Handle(envelope, ct);
    }

    private static async Task Report(Task<Measurement> measurement) =>
        Console.WriteLine((await measurement).ToJson());

    /// <summary>
    /// One arm: warm up, then <see cref="Runs"/> timed runs of <see cref="Iterations"/>
    /// publishes each (median reported), then one untimed allocation pass.
    /// </summary>
    private static async Task<Measurement> Measure(
        int n,
        string arm,
        Func<CancellationToken, ValueTask> body
    )
    {
        var ct = CancellationToken.None;
        for (var i = 0; i < Warmup; i++)
            await body(ct);

        var samples = new double[Runs];
        for (var r = 0; r < Runs; r++)
        {
            // Start every run from a settled heap: a collection landing mid-run is the
            // difference between an outlier and a measurement.
            GC.Collect();
            GC.WaitForPendingFinalizers();

            var started = Stopwatch.GetTimestamp();
            for (var i = 0; i < Iterations; i++)
                await body(ct);
            samples[r] = Stopwatch.GetElapsedTime(started).TotalNanoseconds / Iterations;
        }

        // Allocation pass AFTER the timed ones: GC.GetTotalAllocatedBytes(precise) forces a
        // GC-safe moment, and paying that inside a timed run would charge the arm for it.
        var before = GC.GetTotalAllocatedBytes(precise: true);
        for (var i = 0; i < Iterations; i++)
            await body(ct);
        var bytes = (GC.GetTotalAllocatedBytes(precise: true) - before) / (double)Iterations;

        Array.Sort(samples);
        return new Measurement(
            n,
            arm,
            samples[Runs / 2],
            samples[0],
            samples[Runs - 1],
            bytes,
            Runs
        );
    }

    /// <summary>
    /// A fixed, allocation-free workload whose duration tracks CPU frequency and load - the
    /// in-process counterpart of the load check <c>picohex-perf</c> section 2.5 asks for.
    /// </summary>
    private static double Calibrate()
    {
        var samples = new double[Runs];
        for (var r = 0; r < Runs; r++)
        {
            // Start every run from a settled heap: a collection landing mid-run is the
            // difference between an outlier and a measurement.
            GC.Collect();
            GC.WaitForPendingFinalizers();

            var started = Stopwatch.GetTimestamp();
            var sum = 0L;
            for (var i = 0; i < 20_000_000; i++)
                sum += i;

            // Consume the result so the loop cannot be elided by an optimising JIT.
            PerfSchema.Sink(sum);
            samples[r] = Stopwatch.GetElapsedTime(started).TotalNanoseconds;
        }

        Array.Sort(samples);
        return samples[Runs / 2];
    }

    private sealed record Measurement(
        int N,
        string Arm,
        double MedianNs,
        double MinNs,
        double MaxNs,
        double AllocBytes,
        int Runs
    )
    {
        public string ToJson() =>
            $"{{\"n\":{N},\"arm\":\"{Arm}\",\"median_ns\":{MedianNs:F1},\"min_ns\":{MinNs:F1},"
            + $"\"max_ns\":{MaxNs:F1},\"alloc_b\":{AllocBytes:F0},\"runs\":{Runs}}}";
    }
}

/// <summary>
/// A no-op <see cref="ICommandSender"/>: the envelope bridge resolves the port before any
/// handler runs, so a benchmark needs one registered. Nothing in these arms sends a command.
/// </summary>
internal sealed class NoopCommandSender : ICommandSender
{
    public void Send(Guid actorId, ICommand command) { }

    public ValueTask<TResult> AskAsync<TResult>(Guid actorId, ICommand command) =>
        throw new NotSupportedException("perf harness: AskAsync is not part of a publish");

    public ValueTask<SagaExecution<TResult>> ExecuteSaga<TSaga, TResult>(ICommand command)
        where TSaga : SagaActor =>
        throw new NotSupportedException("perf harness: ExecuteSaga is not part of a publish");
}

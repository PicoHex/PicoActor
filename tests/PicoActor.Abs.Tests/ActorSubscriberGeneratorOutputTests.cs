using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using PicoActor.Gen;

namespace PicoActor.Abs.Tests;

// Verifies the REAL generator output — not mirrored strings. Guards the dispatch invariant:
// ONE transport registration per ASSEMBLY plus one switch ARM per DISTINCT event type (not per
// handler class), so a publish touches one subscriber and still reaches every handler of the
// event type that matched. The delivery body itself lives in the library, so nothing here
// asserts one: EnvelopeBridgeBehaviorTests and EnvelopeDispatchSemanticsTests resolve the
// registration and deliver through it instead.
public sealed class ActorSubscriberGeneratorOutputTests
{
    /// <summary>
    /// The ONE transport registration an assembly emits — the whole per-assembly cost of the
    /// dispatch, and the thing that must not come back per event type.
    /// </summary>
    private const string TransportRegistrationMarker =
        "RegScoped<global::PicoMediator.Abs.ISubscriber<global::PicoActor.Abs.DomainEventEnvelope>>(container, ";

    /// <summary>
    /// One <c>case</c> arm: the entire per-event-type cost of the emitted switch. Counted as a
    /// string rather than a class so it survives any line wrapping.
    /// </summary>
    private const string OneCaseArm = " e: return Deliver(_scope, envelope, e, ct);";

    private const string InputSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        public record Paid(int Id) : IEvent;

        public sealed class PaidHandler : IDomainEventSubscriber<Paid>
        {
            public ValueTask Handle(DomainEventEnvelope<Paid> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }

        public sealed class PaidAuditHandler : IDomainEventSubscriber<Paid>
        {
            public ValueTask Handle(DomainEventEnvelope<Paid> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }

        public record Shipped(Guid Id) : IEvent;

        public sealed class ShippedHandler : IDomainEventSubscriber<Shipped>
        {
            public ValueTask Handle(DomainEventEnvelope<Shipped> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }

        // A PicoMediator subscriber must NOT be picked up — namespace-locked scan.
        public sealed class PaidMediatorSub : ISubscriber<Paid>
        {
            public ValueTask Handle(Paid e, CancellationToken ct) => ValueTask.CompletedTask;
        }
        """;

    private static CSharpCompilation CreateCompilation(string assemblyName, string source)
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var inputTree = CSharpSyntaxTree.ParseText(source, parseOptions);
        return CSharpCompilation.Create(
            assemblyName: assemblyName,
            syntaxTrees: [inputTree],
            references: GetMetadataReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary)
        );
    }

    private static GeneratorDriver RunGenerator(string assemblyName, string? source = null)
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var compilation = CreateCompilation(assemblyName, source ?? InputSource);

        var generator = new ActorSubscriberGenerator();
        return CSharpGeneratorDriver
            .Create([generator.AsSourceGenerator()], parseOptions: parseOptions)
            .RunGeneratorsAndUpdateCompilation(compilation, out _, out _);
    }

    private static MetadataReference[] GetMetadataReferences()
    {
        var trustedPlatformAssemblies = (
            (string?)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")
        )!.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries);

        var refs = trustedPlatformAssemblies
            .Select(static p => MetadataReference.CreateFromFile(p))
            .ToList();

        // AppContext.BaseDirectory, not Assembly.Location: the latter is empty under
        // single-file/AOT packaging and trips IL3000 once the AOT analyzer is on.
        refs.Add(
            MetadataReference.CreateFromFile(
                Path.Combine(AppContext.BaseDirectory, "PicoActor.Abs.dll")
            )
        );
        refs.Add(
            MetadataReference.CreateFromFile(
                Path.Combine(AppContext.BaseDirectory, "PicoMediator.Abs.dll")
            )
        );
        refs.Add(
            MetadataReference.CreateFromFile(
                Path.Combine(AppContext.BaseDirectory, "PicoDI.Abs.dll")
            )
        );
        return [.. refs];
    }

    private static string? FindGeneratedSource(GeneratorDriver driver, string fileNamePart)
    {
        var runResult = driver.GetRunResult();
        foreach (var result in runResult.Results)
        {
            foreach (var source in result.GeneratedSources)
            {
                if (source.HintName.Contains(fileNamePart, StringComparison.Ordinal))
                    return source.SourceText.ToString();
            }
        }

        return null;
    }

    private static int CountOccurrences(string source, string marker) =>
        source.Split(marker, StringSplitOptions.None).Length - 1;

    /// <summary>
    /// Capability-driven generation: an assembly that uses none of the capability gets NO
    /// generated source at all — not an empty configurator, not a configurator with no
    /// registrations. The capability is "domain-event subscription" and a compilation either
    /// has an <c>IDomainEventSubscriber&lt;T&gt;</c> implementation or it does not; when it does
    /// not, <c>GenerateRegistrations</c> returns before building anything.
    /// <para>
    /// This is the one half of "generate only what the assembly uses" that this repository can
    /// state: the other half (switch off one capability while using another) does not exist
    /// here, because there is no second capability — and no attribute-based capability
    /// selector, which would have exactly one subclass.
    /// </para>
    /// </summary>
    [Test]
    public async Task NoSubscriber_UsesNoneOfTheCapability_GeneratesNoSource()
    {
        const string OnlyAnEvent = """
            using PicoActor.Abs;
            using PicoMediator.Abs;

            public sealed record NoSubscriberProbe(int Id) : IEvent;
            """;
        var driver = FixCGeneratorHarness.RunGenerator("NoSubsApp", OnlyAnEvent);
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations");

        await Assert.That(source).IsNull();

        // The same compilation WITH a subscriber does generate — so the null above is the
        // capability rule, not a harness that never runs the generator at all.
        var withSubs = FixCGeneratorHarness.RunGenerator("SubsApp", InputSource);
        await Assert
            .That(FindGeneratedSource(withSubs, "PicoActorSubscriberRegistrations"))
            .IsNotNull();
    }

    [Test]
    public async Task ConfiguratorId_IsStablePerAssembly()
    {
        foreach (var asm in new[] { "myapp", "PicoActor.Tests", "Zapp" })
        {
            var driver = RunGenerator(asm);
            var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations");
            await Assert.That(source).IsNotNull();
            await Assert.That(source!).Contains($"pico-actor::{asm}");
        }
    }

    [Test]
    public async Task OneBridgeRegistrationPerEventType_NotPerHandlerClass()
    {
        var driver = RunGenerator("App");
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations")!;

        // 3 handler classes (Paid ×2, Shipped ×1) → 3 handler registrations. Two of them
        // declare the Paid service key; ShippedHandler is the other service key.
        await Assert
            .That(CountOccurrences(source, "IDomainEventSubscriber<global::Paid>"))
            .IsEqualTo(2);
        await Assert
            .That(CountOccurrences(source, "IDomainEventSubscriber<global::Shipped>"))
            .IsEqualTo(1);

        // exactly 2 switch ARMS (Paid, Shipped) and exactly 1 transport registration:
        // the arm is the per-type cost, the registration is per assembly.
        await Assert.That(CountOccurrences(source, OneCaseArm)).IsEqualTo(2);
        await Assert.That(CountOccurrences(source, "case global::Paid e:")).IsEqualTo(1);
        await Assert.That(CountOccurrences(source, "case global::Shipped e:")).IsEqualTo(1);
        await Assert.That(CountOccurrences(source, TransportRegistrationMarker)).IsEqualTo(1);
    }

    /// <summary>
    /// The delivery logic lives ONCE, in PicoActor.Abs (covered behaviourally by
    /// EnvelopeBridgeBehaviorTests). Generated code may only NAME an event type in a switch arm:
    /// no per-type delivery body, no envelope narrowing, no exception aggregation may come back —
    /// that would re-inflate the file by ~36 lines per distinct event type.
    /// <para>
    /// What REPLACED the per-type bridge here is the opposite of inflation: one dispatcher per
    /// assembly, so the transport subscriber count a publish walks is 1 instead of N. One Handle
    /// body in the file is therefore correct; two would mean a class per event type came back.
    /// </para>
    /// </summary>
    [Test]
    public async Task GeneratedSource_RegistersOneDispatcher_OneArmPerEventType_NoDeliveryBody()
    {
        var driver = RunGenerator("App");
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations")!;

        // The event type is named as a CLOSED pattern in the switch — a compile-time type, never
        // a reflected one (no MakeGenericType / Activator: AOT stays safe), and the arm returns
        // the library's typed delivery for exactly that type.
        await Assert
            .That(source)
            .Contains("case global::Paid e: return Deliver(_scope, envelope, e, ct);");
        await Assert
            .That(source)
            .Contains("case global::Shipped e: return Deliver(_scope, envelope, e, ct);");
        await Assert.That(CountOccurrences(source, OneCaseArm)).IsEqualTo(2);

        // ONE transport registration for the assembly, under the transport key.
        await Assert.That(CountOccurrences(source, TransportRegistrationMarker)).IsEqualTo(1);
        await Assert.That(CountOccurrences(source, "internal sealed class")).IsEqualTo(1);
        await Assert.That(CountOccurrences(source, " Handle(")).IsEqualTo(1);

        // ...and none of the per-type delivery body survives.
        await Assert.That(source).DoesNotContain("if (envelope.Event is");
        await Assert.That(source).DoesNotContain("TryGetServices");
        await Assert.That(source).DoesNotContain("DomainEventEnvelope<");
        await Assert.That(source).DoesNotContain("AggregateException");
        await Assert.That(source).DoesNotContain("ICommandSender is not registered");
    }

    private const string DerivedEventSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;
        using System.Threading.Tasks;

        public abstract record OrderEvent(int Id) : IEvent;

        public sealed record OrderPaid(int Id) : OrderEvent(Id);

        public sealed class OrderPaidHandler : IDomainEventSubscriber<OrderPaid>
        {
            public ValueTask Handle(DomainEventEnvelope<OrderPaid> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }

        public sealed class OrderEventHandler : IDomainEventSubscriber<OrderEvent>
        {
            public ValueTask Handle(DomainEventEnvelope<OrderEvent> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }
        """;

    /// <summary>
    /// The arms are emitted MOST SPECIFIC FIRST, and that is load-bearing twice over.
    /// <para>
    /// Semantics: an arm matches with <c>is</c>, so a base arm placed first swallows every derived
    /// event and the derived event's own subscribers never see it (pinned behaviourally by
    /// EnvelopeDispatchSemanticsTests).
    /// </para>
    /// <para>
    /// Compilability: the same rule makes the reverse order a HARD ERROR — CS8120, "the switch
    /// case is unreachable", because a base pattern subsumes every derived pattern after it.
    /// Measured: PicoMediator.Gen emits its own arms in name order and fails to compile as soon
    /// as an assembly declares a concrete base/derived event pair; this assertion is the guard
    /// that PicoActor.Gen cannot inherit that bug.
    /// </para>
    /// </summary>
    [Test]
    public async Task DerivedEventArm_IsEmittedBeforeItsBaseArm()
    {
        var driver = RunGenerator("App", DerivedEventSource);
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations")!;

        var derivedArm = source.IndexOf("case global::OrderPaid e:", StringComparison.Ordinal);
        var baseArm = source.IndexOf("case global::OrderEvent e:", StringComparison.Ordinal);
        await Assert.That(derivedArm).IsGreaterThan(-1);
        await Assert.That(baseArm).IsGreaterThan(-1);
        await Assert.That(derivedArm).IsLessThan(baseArm);

        await Assert
            .That(
                driver
                    .GetRunResult()
                    .Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error)
            )
            .IsEmpty();

        // And it COMPILES: the ordering above is not style, it is the difference between a switch
        // that works and CS8120 ("the switch case is unreachable"). Text assertions cannot see
        // that; compiling the emitted tree against the real PicoActor.Abs can.
        var errors = FixCGeneratorHarness.CompileWithGenerator(
            "App",
            DerivedEventSource,
            LanguageVersion.Preview
        );
        await Assert
            .That(string.Join(Environment.NewLine, errors.Select(static e => e.ToString())))
            .IsEmpty();
    }

    [Test]
    public async Task Subscriber_InNamespaceLockedToPicoActorAbs()
    {
        var driver = RunGenerator("App");
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations")!;

        // the generator must only react to PicoActor.Abs.IDomainEventSubscriber`1 —
        // a PicoMediator ISubscriber in the input must NOT generate anything extra
        await Assert.That(source).DoesNotContain("ISubscriber<global::Paid>");
    }

    // ═══════════════════════════════════════════════════════════
    // Incremental behavior
    // ═══════════════════════════════════════════════════════════

    /// <summary>
    /// An edit that changes neither the subscriber set nor the assembly name must not
    /// re-run source generation: a Compilation instance changes on every edit, so feeding
    /// the whole CompilationProvider into RegisterSourceOutput invalidates the output on
    /// every keystroke.
    /// </summary>
    [Test]
    public async Task Generator_UnrelatedEdit_DoesNotRerunSourceOutput()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var compilation1 = CreateCompilation("App", InputSource);
        var compilation2 = compilation1.AddSyntaxTrees(
            CSharpSyntaxTree.ParseText(
                "internal sealed class UnrelatedEdit { } // no subscriber here",
                parseOptions
            )
        );

        var driver = CSharpGeneratorDriver.Create(
            [new ActorSubscriberGenerator().AsSourceGenerator()],
            parseOptions: parseOptions,
            driverOptions: new GeneratorDriverOptions(
                IncrementalGeneratorOutputKind.None,
                trackIncrementalGeneratorSteps: true
            )
        );

        driver = (CSharpGeneratorDriver)driver.RunGenerators(compilation1);
        driver = (CSharpGeneratorDriver)driver.RunGenerators(compilation2);

        var reasons = driver
            .GetRunResult()
            .Results[0]
            .TrackedOutputSteps.SelectMany(kv => kv.Value)
            .SelectMany(step => step.Outputs)
            .Select(o => o.Reason)
            .ToArray();

        await Assert.That(reasons).IsNotEmpty();
        await Assert
            .That(
                reasons.All(r =>
                    r == IncrementalStepRunReason.Cached || r == IncrementalStepRunReason.Unchanged
                )
            )
            .IsTrue();
    }

    // ═══════════════════════════════════════════════════════════
    // Constructor selection / generated-shape robustness
    // ═══════════════════════════════════════════════════════════

    private const string MultiCtorSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        public interface IMyDep { }

        public record Paid(int Id) : IEvent;

        // Parameterless ctor declared FIRST: DI resolves the greediest ctor, so the
        // generated factory must pick the IMyDep one.
        public sealed class TwoCtorHandler : IDomainEventSubscriber<Paid>
        {
            private readonly IMyDep? _dep;

            public TwoCtorHandler() { }

            public TwoCtorHandler(IMyDep dep) => _dep = dep;

            public ValueTask Handle(DomainEventEnvelope<Paid> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }
        """;

    [Test]
    public async Task HandlerWithMultipleConstructors_UsesGreediestConstructor()
    {
        var driver = RunGenerator("App", MultiCtorSource);
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations")!;

        await Assert
            .That(source)
            .Contains(
                "new global::TwoCtorHandler((global::IMyDep)scope.GetService(typeof(global::IMyDep)))"
            );
    }

    private const string CollidingNamesSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        namespace My
        {
            public record Event(int Id) : IEvent;
        }

        // Sanitizes to the same identifier as global::My.Event — used to collide as two
        // generated bridge CLASS names (CS0101); a generic registration cannot.
        public record My_Event(int Id) : IEvent;

        public sealed class EventHandler : IDomainEventSubscriber<My.Event>
        {
            public ValueTask Handle(DomainEventEnvelope<My.Event> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }

        public sealed class MyEventHandler : IDomainEventSubscriber<My_Event>
        {
            public ValueTask Handle(DomainEventEnvelope<My_Event> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }
        """;

    [Test]
    public async Task EventTypesWithCollidingSanitizedNames_StayDistinctRegistrations()
    {
        var driver = RunGenerator("App", CollidingNamesSource);
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations")!;

        // Two event types → two switch ARMS whose patterns are spelled apart. A name-mangled
        // class could collide here (that is why BuildBridgeNames existed); a type pattern cannot,
        // so the collision-suffix machinery is gone.
        await Assert.That(CountOccurrences(source, OneCaseArm)).IsEqualTo(2);
        await Assert.That(CountOccurrences(source, "case global::My.Event e:")).IsEqualTo(1);
        await Assert.That(CountOccurrences(source, "case global::My_Event e:")).IsEqualTo(1);

        // And the file still compiles as one tree (duplicate type would be CS0101).
        await Assert
            .That(
                driver
                    .GetRunResult()
                    .Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error)
            )
            .IsEmpty();
    }

    // ═══════════════════════════════════════════════════════════
    // Declaration-shape coverage: records are first-class handlers, and
    // unregistrable shapes must produce a diagnostic instead of broken code
    // ═══════════════════════════════════════════════════════════

    private const string RecordSubscriberSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        public record Paid(int Id) : IEvent;

        public sealed record PaidHandler : IDomainEventSubscriber<Paid>
        {
            public ValueTask Handle(DomainEventEnvelope<Paid> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }
        """;

    [Test]
    public async Task RecordSubscriber_IsDiscovered()
    {
        var driver = RunGenerator("App", RecordSubscriberSource);
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations");

        await Assert.That(source).IsNotNull();
        await Assert.That(source!).Contains("IDomainEventSubscriber<global::Paid>");
        await Assert.That(source!).Contains("new global::PaidHandler()");
    }

    private const string PrivateCtorSubscriberSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        public record Paid(int Id) : IEvent;

        public sealed class PrivateCtorHandler : IDomainEventSubscriber<Paid>
        {
            private PrivateCtorHandler() { }

            public ValueTask Handle(DomainEventEnvelope<Paid> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }
        """;

    [Test]
    public async Task PrivateCtorSubscriber_ReportsDiagnostic_AndIsNotRegistered()
    {
        var driver = RunGenerator("App", PrivateCtorSubscriberSource);
        var result = driver.GetRunResult();

        // PICA001 instead of emitting `new PrivateCtorHandler()` (CS0122 in consumer builds)
        await Assert.That(result.Diagnostics.Any(d => d.Id == "PICA001")).IsTrue();

        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations");
        await Assert.That(source is null || !source.Contains("PrivateCtorHandler")).IsTrue();
    }

    private const string InternalCtorSubscriberSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        public interface IMyDep { }

        public record Paid(int Id) : IEvent;

        public sealed class InternalDepCtorHandler : IDomainEventSubscriber<Paid>
        {
            internal InternalDepCtorHandler(IMyDep dep) { }

            public ValueTask Handle(DomainEventEnvelope<Paid> envelope, ICommandSender sender, CancellationToken ct)
                => ValueTask.CompletedTask;
        }
        """;

    [Test]
    public async Task InternalCtorSubscriberWithDependency_IsResolvedViaDi()
    {
        var driver = RunGenerator("App", InternalCtorSubscriberSource);
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations");

        await Assert.That(source).IsNotNull();
        await Assert
            .That(source!)
            .Contains(
                "new global::InternalDepCtorHandler((global::IMyDep)scope.GetService(typeof(global::IMyDep)))"
            );
    }
}

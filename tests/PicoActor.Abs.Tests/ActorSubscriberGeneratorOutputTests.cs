using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using PicoActor.Gen;

namespace PicoActor.Abs.Tests;

// Verifies the REAL generator output — not mirrored strings. Guards the
// multi-subscriber invariant: one envelope bridge REGISTRATION per DISTINCT event type
// (not per handler class), so two handlers for the same event both receive it. The bridge
// class itself is now a single generic library type, so nothing here asserts a generated
// Handle body: EnvelopeBridgeBehaviorTests resolves the registration and delivers through
// it instead.
public sealed class ActorSubscriberGeneratorOutputTests
{
    /// <summary>The one marker a bridge registration emits; counted instead of classes.</summary>
    private const string BridgeRegistrationMarker =
        "static s => new global::PicoActor.Abs.EnvelopeSubscriberBridge<";

    private const string InputSource = """
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        public record Paid(int Id) : IDomainEvent;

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

        public record Shipped(Guid Id) : IDomainEvent;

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

        // exactly 2 bridge registrations (Paid, Shipped), each closing over its own type
        await Assert.That(CountOccurrences(source, BridgeRegistrationMarker)).IsEqualTo(2);
        await Assert
            .That(CountOccurrences(source, "EnvelopeSubscriberBridge<global::Paid>("))
            .IsEqualTo(1);
        await Assert
            .That(CountOccurrences(source, "EnvelopeSubscriberBridge<global::Shipped>("))
            .IsEqualTo(1);
    }

    /// <summary>
    /// The bridge logic now lives ONCE, in PicoActor.Abs.EnvelopeSubscriberBridge&lt;TEvent&gt;
    /// (covered behaviorally by EnvelopeBridgeBehaviorTests). Generated code may only name
    /// it: no Handle body, no envelope narrowing, no exception aggregation may come back —
    /// that would re-inflate the file by ~36 lines per distinct event type.
    /// </summary>
    [Test]
    public async Task GeneratedSource_RegistersTheGenericBridge_AndCarriesNoHandleBody()
    {
        var driver = RunGenerator("App");
        var source = FindGeneratedSource(driver, "PicoActorSubscriberRegistrations")!;

        // The single library type is named, per event type, as a CLOSED generic argument — a
        // compile-time type, never a reflected one (no MakeGenericType: AOT stays safe)...
        await Assert
            .That(source)
            .Contains("global::PicoActor.Abs.EnvelopeSubscriberBridge<global::Paid>");
        // ...and it reaches the container through the one-line helper, whose generic argument IS
        // the service type. Asserting the service type here (rather than a typeof(...) at the call
        // site) keeps the check about WHAT is registered while allowing the collapsed shape.
        await Assert
            .That(source)
            .Contains(
                "Reg<global::PicoMediator.Abs.ISubscriber<global::PicoActor.Abs.DomainEventEnvelope>>"
            );

        // ...and none of the per-type body survives.
        await Assert.That(source).DoesNotContain("Handle(");
        await Assert.That(source).DoesNotContain("if (envelope.Event is");
        await Assert.That(source).DoesNotContain("TryGetServices");
        await Assert.That(source).DoesNotContain("DomainEventEnvelope<");
        await Assert.That(source).DoesNotContain("AggregateException");
        await Assert.That(source).DoesNotContain("ICommandSender is not registered");
        await Assert.That(source).DoesNotContain("internal sealed class");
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

        public record Paid(int Id) : IDomainEvent;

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
            public record Event(int Id) : IDomainEvent;
        }

        // Sanitizes to the same identifier as global::My.Event — used to collide as two
        // generated bridge CLASS names (CS0101); a generic registration cannot.
        public record My_Event(int Id) : IDomainEvent;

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

        // Two event types → two registrations whose generic arguments are spelled apart.
        // A name-mangled class could collide here (that is why BuildBridgeNames existed);
        // an explicit type argument cannot, so the collision-suffix machinery is gone.
        await Assert.That(CountOccurrences(source, BridgeRegistrationMarker)).IsEqualTo(2);
        await Assert
            .That(CountOccurrences(source, "EnvelopeSubscriberBridge<global::My.Event>("))
            .IsEqualTo(1);
        await Assert
            .That(CountOccurrences(source, "EnvelopeSubscriberBridge<global::My_Event>("))
            .IsEqualTo(1);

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

        public record Paid(int Id) : IDomainEvent;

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

        public record Paid(int Id) : IDomainEvent;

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

        public record Paid(int Id) : IDomainEvent;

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

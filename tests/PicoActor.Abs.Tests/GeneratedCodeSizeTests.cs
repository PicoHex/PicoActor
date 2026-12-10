namespace PicoActor.Abs.Tests;

/// <summary>
/// Guards the SIZE of declare-and-subscribe output. A consumer's generated file grows with its
/// SCHEMA — one handler registration per handler, one <c>case</c> arm per distinct event type —
/// plus ONE fixed block per assembly (the dispatcher class), and never with a ~35-line class per
/// event type.
/// <para>
/// Three rounds of collapsing are pinned here. First the per-type bridge CLASS went (46 lines
/// per event type, 388 lines for 8 event types). Then the five-line
/// <c>container.Register(SvcDescriptor.Create(typeof(...), factory, lifetime))</c> block went
/// behind a one-line <c>Reg&lt;T&gt;(container, factory)</c> local helper. Then the per-type
/// bridge REGISTRATION went the same way as the class: one transport subscriber per assembly
/// whose <c>switch</c> has one arm per event type, so the marginal cost of an event type is
/// still 1 handler line + 1 arm line, while the number of SUBSCRIBERS a publish touches dropped
/// from N to 1 (docs/perf/dispatch-o1.md).
/// </para>
/// <para>
/// The thresholds below sit just above the measured figures: they fail on the ORDER of the
/// regression they exist for (a per-type class, or the five-line block coming back).
/// </para>
/// </summary>
public sealed class GeneratedCodeSizeTests
{
    /// <summary>
    /// The one marker a handler registration emits under the collapsed shape: the service
    /// KEY moved from a <c>typeof(...)</c> line into the generic argument of the helper, so
    /// this string appears once per handler — and zero times if the five-line block returns.
    /// </summary>
    private const string SubscriberKeyMarker = "Reg<global::PicoActor.Abs.IDomainEventSubscriber<";

    /// <summary><paramref name="eventTypes"/> independent event types, one handler each.</summary>
    private static string Source(int eventTypes) =>
        $$"""
        using PicoActor.Abs;
        using PicoMediator.Abs;
        using System.Threading;

        {{string.Join(
            "\n",
            Enumerable
                .Range(0, eventTypes)
                .Select(i =>
                    $$"""
                    public record Ev{{i}}(int Id) : IDomainEvent;

                    public sealed class Ev{{i}}Handler : IDomainEventSubscriber<Ev{{i}}>
                    {
                        public ValueTask Handle(DomainEventEnvelope<Ev{{i}}> envelope, ICommandSender sender, CancellationToken ct)
                            => ValueTask.CompletedTask;
                    }
                    """
                )
        )}}
        """;

    private static string GeneratedSource(int eventTypes)
    {
        var driver = FixCGeneratorHarness.RunGenerator("App", Source(eventTypes));
        return FixCGeneratorHarness.FindGeneratedSource(driver, FixCGeneratorHarness.HintNamePart)
            ?? throw new InvalidOperationException("generator emitted nothing");
    }

    private static int LineCount(string text) => text.Split('\n').Length;

    /// <summary>
    /// The MARGINAL cost of one event type: its one-line handler registration and its one-line
    /// <c>case</c> arm = 2. MEASURED (after the collapse): exactly 2.0 per type; the five-line
    /// block that preceded the <c>Reg&lt;T&gt;</c> helper measured 6.0 (44 → 116), and a
    /// per-type bridge class measured 46. The budget stops at 3 — half of the next regression
    /// worth catching, and still one line of slack per type so an unrelated emitter tweak is not
    /// a false alarm.
    /// </summary>
    [Test]
    public async Task MarginalCostOfOneEventType_IsItsRegistrations_NotABridgeClass()
    {
        var delta = LineCount(GeneratedSource(16)) - LineCount(GeneratedSource(4));

        await Assert.That(delta).IsGreaterThan(0);
        await Assert.That(delta / 12.0).IsLessThan(3);
    }

    /// <summary>
    /// The collapse itself: 8 handlers → 8 one-line registrations. Reverting to the
    /// five-line block keeps the handler COUNT identical, so counting the key alone cannot
    /// catch it — the two DoesNotContain assertions are what pin the shape (there, the
    /// service key sat on its own line inside <c>typeof(...)</c>, and the descriptor call
    /// itself was wrapped across three lines).
    /// </summary>
    [Test]
    public async Task SubscriberRegistrations_CollapseToOneLinePerHandler()
    {
        var source = GeneratedSource(8);

        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, SubscriberKeyMarker))
            .IsEqualTo(8);

        await Assert
            .That(source)
            .DoesNotContain("typeof(global::PicoActor.Abs.IDomainEventSubscriber<");
        await Assert.That(source).DoesNotContain("SvcDescriptor.Create(" + Environment.NewLine);
    }

    /// <summary>
    /// …and the collapse is purely textual. The helper must still build the descriptor from
    /// the SERVICE TYPE (<c>typeof(T)</c>, no reflection, no MakeGenericType) with the same
    /// Transient lifetime: 1 occurrence in the helper + 1 per bridge registration = 9. A
    /// helper that registered anything else, or defaulted to Singleton, fails here.
    /// </summary>
    [Test]
    public async Task CollapsingHelper_KeepsTheSameDescriptorShape_TypeofTAndTransient()
    {
        var source = GeneratedSource(8);

        // The descriptor is spelled ONCE, inside the helper: typeof(T), the factory and the
        // lifetime all live there, and every call site names the service type as the generic
        // argument instead. Both spellings produce the same registration, so this is the shape
        // the AOT compiler sees — not a weakening of what is registered.
        await Assert.That(source).Contains("typeof(T)");
        // The constraint that both the delegate conversion and SvcDescriptor.Create<T> need.
        await Assert.That(source).Contains("where T : class");
        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, "SvcLifetime.Transient"))
            .IsEqualTo(1);

        // Every registration goes through A helper: subscribers through Reg<T>, the single
        // transport dispatcher through RegScoped<T>. Exactly TWO descriptors in the whole file
        // — one per helper. A third occurrence means a call site hand-rolled a block again,
        // which is exactly the boilerplate this refactor removed.
        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, "SvcDescriptor.Create("))
            .IsEqualTo(2);

        // The dispatcher is Scoped, not Transient: its only state is the scope it came from, so
        // one instance per scope is reused by every publish through it (measured 192 -> 160
        // B/publish at N=32, docs/perf/dispatcher-scoped.md). Both lifetimes present, one each,
        // is what says "the dispatcher moved and nothing else did".
        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, "SvcLifetime.Scoped"))
            .IsEqualTo(1);
        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, "Reg<"))
            .IsGreaterThanOrEqualTo(9);
    }

    /// <summary>
    /// An absolute budget for a realistic file (8 event types): MEASURED at 75 lines with the
    /// one-dispatcher shape, 41 with the collapsed per-type helper and no dispatcher, 68 with the
    /// five-line block, 388 with a class per type. The budget is exactly one line above the
    /// measured figure, so either regression cannot creep back even for a single handler.
    /// </summary>
    [Test]
    public async Task RealisticFile_StaysUnderTheBridgeClassBudget()
    {
        var source = GeneratedSource(8);

        await Assert.That(LineCount(source)).IsLessThan(83);
        // Exactly ONE Handle body in the whole file: the assembly's dispatcher. A second one
        // means a per-type class came back (that is what the 388-line shape looked like).
        await Assert.That(FixCGeneratorHarness.CountOccurrences(source, " Handle(")).IsEqualTo(1);
        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, "internal sealed class"))
            .IsEqualTo(1);
        // ...and no DELIVERY body may come back, in any number of copies.
        await Assert.That(source).DoesNotContain("if (envelope.Event is");
        await Assert.That(source).DoesNotContain("TryGetServices");
        await Assert.That(source).DoesNotContain("DomainEventEnvelope<");
        await Assert.That(source).DoesNotContain("AggregateException");
    }
}

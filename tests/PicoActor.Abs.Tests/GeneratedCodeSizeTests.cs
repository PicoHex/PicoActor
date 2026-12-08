namespace PicoActor.Abs.Tests;

/// <summary>
/// Guards the SIZE of declare-and-subscribe output. The bridge logic lives once, in
/// PicoActor.Abs, so a consumer's generated file grows with its SCHEMA — one handler
/// registration per handler, one bridge registration per distinct event type — and never with
/// a ~35-line class per event type.
/// <para>
/// Two rounds of collapsing are pinned here. First the per-type bridge CLASS went (46 lines
/// per event type, 388 lines for 8 event types). Then the five-line
/// <c>container.Register(SvcDescriptor.Create(typeof(...), factory, lifetime))</c> block went
/// behind a one-line <c>Reg&lt;T&gt;(container, factory)</c> local helper: one handler now
/// costs ONE line, and one event type 1 + 1 = 2.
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
    /// The MARGINAL cost of one event type: its one-line handler registration and its
    /// one-line bridge registration = 2. MEASURED: 33 lines at 4 event types, 57 at 16, i.e.
    /// exactly 2.0 per type; the five-line block that preceded the helper measured 6.0
    /// (44 → 116), and a per-type bridge class measured 46. The budget stops at 3 — half of
    /// the next regression worth catching, and still one line of slack per type so an
    /// unrelated emitter tweak is not a false alarm.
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

        // Every registration — subscribers AND bridges — goes through the helper, so the
        // descriptor is spelled exactly ONCE in the whole file: inside Reg<T>. A second
        // occurrence means a call site hand-rolled a block again, which is exactly the
        // boilerplate this refactor removed.
        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, "SvcDescriptor.Create("))
            .IsEqualTo(1);
        await Assert
            .That(FixCGeneratorHarness.CountOccurrences(source, "Reg<"))
            .IsGreaterThanOrEqualTo(9);
    }

    /// <summary>
    /// An absolute budget for a realistic file (8 event types): MEASURED at 41 lines with the
    /// collapsed helper, 68 with the five-line block, 388 with a class per type. The budget is
    /// exactly one line above the measured figure, so the five-line block cannot creep back
    /// even for a single handler.
    /// </summary>
    [Test]
    public async Task RealisticFile_StaysUnderTheBridgeClassBudget()
    {
        var source = GeneratedSource(8);

        await Assert.That(LineCount(source)).IsLessThan(42);
        // No per-type body may come back at all, regardless of how it is line-wrapped.
        await Assert.That(source).DoesNotContain("Handle(");
        await Assert.That(source).DoesNotContain("internal sealed class");
    }
}

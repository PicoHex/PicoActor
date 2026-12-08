namespace PicoActor.Abs.Tests;

/// <summary>
/// Guards the SIZE of declare-and-subscribe output. The bridge logic lives once, in
/// PicoActor.Abs, so a consumer's generated file grows with its SCHEMA — one handler
/// registration per handler, one bridge registration per distinct event type — and never with
/// a ~35-line class per event type.
/// <para>
/// Both thresholds are measured against the real generator, on a fixed input shape, and both
/// were verified to go RED against the previous per-type emitter: there an added event type
/// cost 46 lines and 8 event types produced 388 lines; here it costs 7 and 60.
/// </para>
/// </summary>
public sealed class GeneratedCodeSizeTests
{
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
    /// The MARGINAL cost of one event type: its handler registration (5 lines + blank) and its
    /// bridge registration (1 line) = 7. A per-type bridge class added 35 lines and a blank on
    /// top of that, i.e. 46 — so this budget of 12 cannot be met while any per-type body is
    /// emitted, and it does not hard-code today's exact 7 either.
    /// </summary>
    [Test]
    public async Task MarginalCostOfOneEventType_IsItsRegistrations_NotABridgeClass()
    {
        var delta = LineCount(GeneratedSource(16)) - LineCount(GeneratedSource(4));

        await Assert.That(delta / 12.0).IsGreaterThan(0);
        await Assert.That(delta / 12.0).IsLessThan(12);
    }

    /// <summary>
    /// An absolute budget for a realistic file (8 event types): ~60 lines here, 388 with a
    /// class per type. Deliberately loose — it fails on the ORDER of the defect, not on a
    /// one-line drift that would turn a refactor into a flaky test.
    /// </summary>
    [Test]
    public async Task RealisticFile_StaysUnderTheBridgeClassBudget()
    {
        var source = GeneratedSource(8);

        await Assert.That(LineCount(source)).IsLessThan(150);
        // No per-type body may come back at all, regardless of how it is line-wrapped.
        await Assert.That(source).DoesNotContain("Handle(");
        await Assert.That(source).DoesNotContain("internal sealed class");
    }
}

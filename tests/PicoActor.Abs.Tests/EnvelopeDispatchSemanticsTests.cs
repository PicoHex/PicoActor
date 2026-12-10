using PicoDI;
using PicoDI.Abs;

namespace PicoActor.Abs.Tests;

// Declared here, in a REAL assembly, so the generated dispatcher (PicoActor.Gen) sees them:
// these tests exercise emitted code end to end, never a mirror of it.

/// <summary>A base event with a subscriber; its leaf has none of its own.</summary>
internal abstract record LeafProbeBase(int Value) : IDomainEvent;

internal sealed record LeafProbeLeaf(int Value) : LeafProbeBase(Value);

internal sealed class LeafProbeBaseHandler : IDomainEventSubscriber<LeafProbeBase>
{
    public static readonly List<DomainEventEnvelope<LeafProbeBase>> Received = [];

    public ValueTask Handle(
        DomainEventEnvelope<LeafProbeBase> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    )
    {
        Received.Add(envelope);
        return default;
    }
}

/// <summary>
/// A base event AND its leaf event, both with subscribers. The base MUST stay abstract: a
/// CONCRETE base/derived pair makes PicoMediator.Gen's own generated dispatcher fail to compile
/// (CS8120, "the switch case is unreachable") because it emits its arms in NAME order - ancestor
/// first - and a base pattern subsumes every derived pattern after it. That is exactly the
/// ordering rule PicoActor.Gen must respect, which is why its arms are emitted
/// most-specific-first (see ActorSubscriberGeneratorOutputTests). Found while writing this test;
/// upstream, out of this lane's scope, reported rather than worked around silently.
/// </summary>
internal abstract record BothProbeBase(int Value) : IDomainEvent;

internal sealed record BothProbeLeaf(int Value) : BothProbeBase(Value);

internal sealed class BothProbeBaseHandler : IDomainEventSubscriber<BothProbeBase>
{
    public static readonly List<DomainEventEnvelope<BothProbeBase>> Received = [];

    public ValueTask Handle(
        DomainEventEnvelope<BothProbeBase> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    )
    {
        Received.Add(envelope);
        return default;
    }
}

internal sealed class BothProbeLeafHandler : IDomainEventSubscriber<BothProbeLeaf>
{
    public static readonly List<DomainEventEnvelope<BothProbeLeaf>> Received = [];

    public ValueTask Handle(
        DomainEventEnvelope<BothProbeLeaf> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    )
    {
        Received.Add(envelope);
        return default;
    }
}

/// <summary>
/// The ONE semantic difference an O(1) dispatch introduces, pinned so that it is a decision and
/// not an accident (<c>docs/perf/dispatch-o1.md</c> section 5).
/// <para>
/// The per-event-type bridges matched with <c>envelope.Event is TEvent</c>, so a derived event
/// was delivered to its own subscribers AND to every subscribed ancestor. A generated
/// <c>switch</c> matches with <c>is</c> too, but a switch picks exactly ONE arm, so the arms are
/// emitted most-specific-first and the most specific SUBSCRIBED type wins.
/// </para>
/// <para>
/// Two consequences, both asserted here:
/// <list type="bullet">
/// <item>a derived event whose own type has NO subscriber keeps reaching the ancestor's
/// subscribers — the common "publish a specialisation to one generic listener" case is
/// unchanged, and it is also what makes another assembly's dispatcher work (it only has the base
/// arm, and <c>is</c> still matches);</item>
/// <item>when BOTH levels have subscribers, only the most specific one receives it. The old
/// duplicate delivery is not reproduced.</item>
/// </list>
/// </para>
/// </summary>
[NotInParallel]
public sealed class EnvelopeDispatchSemanticsTests
{
    private static async Task<SvcContainer> NewContainerAsync()
    {
        var container = new SvcContainer();
        container.Register(
            typeof(ICommandSender),
            static _ => new BridgeNoopSender(),
            SvcLifetime.Singleton
        );
        container.Build();
        return container;
    }

    /// <summary>
    /// One publish: the transport envelope reaches every registered
    /// <see cref="ISubscriber{TEvent}"/> of <see cref="DomainEventEnvelope"/> — the real
    /// fan-out, so these tests do not depend on how many of them the generator emitted.
    /// </summary>
    private static async Task PublishAsync(ISvcScope scope, IDomainEvent e)
    {
        var envelope = new DomainEventEnvelope(Guid.CreateVersion7(), 1ul, e);
        if (!scope.TryGetServices(typeof(ISubscriber<DomainEventEnvelope>), out var bridges))
            return;

        foreach (var bridge in bridges!)
            await ((ISubscriber<DomainEventEnvelope>)bridge).Handle(
                envelope,
                CancellationToken.None
            );
    }

    [Test]
    public async Task DerivedEventWithoutItsOwnSubscriber_StillReachesTheBaseSubscriber()
    {
        LeafProbeBaseHandler.Received.Clear();

        await using var container = await NewContainerAsync();
        await using var scope = container.CreateScope();

        await PublishAsync(scope, new LeafProbeLeaf(3));

        await Assert.That(LeafProbeBaseHandler.Received.Count).IsEqualTo(1);
        await Assert.That(LeafProbeBaseHandler.Received[0].Event.Value).IsEqualTo(3);
    }

    [Test]
    public async Task DerivedEventWithItsOwnSubscriber_GoesToTheMostSpecificOneOnly()
    {
        BothProbeBaseHandler.Received.Clear();
        BothProbeLeafHandler.Received.Clear();

        await using var container = await NewContainerAsync();
        await using var scope = container.CreateScope();

        await PublishAsync(scope, new BothProbeLeaf(4));

        await Assert.That(BothProbeLeafHandler.Received.Count).IsEqualTo(1);
        await Assert.That(BothProbeBaseHandler.Received.Count).IsEqualTo(0);
    }
}

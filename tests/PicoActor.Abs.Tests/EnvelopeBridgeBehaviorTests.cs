using PicoDI;
using PicoDI.Abs;

namespace PicoActor.Abs.Tests;

/// <summary>
/// Behavior of the envelope bridge AS EMITTED: the real generator runs inside this test
/// assembly, so the handlers in <c>BridgeProbeHandlers.cs</c> are auto-registered by
/// generated code. Nothing here mirrors generated source.
/// <para>
/// Delivery mirrors a publish: the transport envelope goes to EVERY registered
/// <see cref="ISubscriber{TEvent}"/> of <see cref="DomainEventEnvelope"/>, and each bridge
/// takes the one it recognizes. That is the real fan-out — it needs no knowledge of how a
/// bridge is named or shaped, so these tests survive any change of bridge representation.
/// </para>
/// <para>
/// They replace the old "the generated file contains this class / this method body"
/// assertions: once the bridge became a generic library type, the only honest thing left to
/// assert about generated code is its SHAPE (see ActorSubscriberGeneratorOutputTests).
/// </para>
/// </summary>
[NotInParallel]
public sealed class EnvelopeBridgeBehaviorTests
{
    private static readonly Type TransportType = typeof(ISubscriber<DomainEventEnvelope>);

    private static SvcContainer NewContainer(bool registerSender)
    {
        var container = new SvcContainer();
        if (registerSender)
            container.Register(
                typeof(ICommandSender),
                _ => new BridgeNoopSender(),
                SvcLifetime.Singleton
            );
        container.Build();
        return container;
    }

    /// <summary>Every bridge the generator registered in this assembly.</summary>
    private static ISubscriber<DomainEventEnvelope>[] Bridges(ISvcScope scope) =>
        [
            .. ((IReadOnlyList<object>)scope.GetServices(TransportType)).Cast<
                ISubscriber<DomainEventEnvelope>
            >(),
        ];

    /// <summary>One publish: the transport envelope reaches every registered bridge.</summary>
    private static async Task PublishAsync(
        ISvcScope scope,
        Guid actorId,
        ulong version,
        IDomainEvent e
    )
    {
        var envelope = new DomainEventEnvelope(actorId, version, e);
        foreach (var bridge in Bridges(scope))
            await bridge.Handle(envelope, CancellationToken.None).ConfigureAwait(false);
    }

    [Test]
    public async Task OneEventType_TwoHandlers_BothReceiveTheSameTypedEnvelope()
    {
        BridgeProbeHandler.Received.Clear();
        BridgeProbeAuditHandler.Received.Clear();

        await using var container = NewContainer(registerSender: true);
        await using var scope = container.CreateScope();

        var e = new BridgeProbeEvent(7);
        var actorId = Guid.CreateVersion7();
        await PublishAsync(scope, actorId, 11ul, e);

        await Assert.That(BridgeProbeHandler.Received.Count).IsEqualTo(1);
        await Assert.That(BridgeProbeAuditHandler.Received.Count).IsEqualTo(1);

        // Both got the SAME typed envelope instance, carrying the source context verbatim.
        var first = BridgeProbeHandler.Received[0];
        await Assert.That(ReferenceEquals(first, BridgeProbeAuditHandler.Received[0])).IsTrue();
        await Assert.That(ReferenceEquals(first.Event, e)).IsTrue();
        await Assert.That(first.ActorId).IsEqualTo(actorId);
        await Assert.That(first.Version).IsEqualTo(11ul);
    }

    [Test]
    public async Task AllHandlersThrowing_SurfaceOneAggregateExceptionCarryingEveryFailure()
    {
        await using var container = NewContainer(registerSender: true);
        await using var scope = container.CreateScope();

        var ex = await Assert
            .That(async () =>
                await PublishAsync(scope, Guid.CreateVersion7(), 1ul, new BridgeBoomEvent())
            )
            .Throws<AggregateException>();

        // ONE delivery, two failing handlers, BOTH failures reported in the one exception.
        await Assert.That(ex!.InnerExceptions.Count).IsEqualTo(2);
        await Assert
            .That(
                string.Join(
                    "|",
                    ex.InnerExceptions.Select(static i => i.Message).Order(StringComparer.Ordinal)
                )
            )
            .IsEqualTo("bridge-boom-1|bridge-boom-2");
    }

    [Test]
    public async Task MissingCommandSender_ThrowsTheActionableMessageVerbatim()
    {
        await using var container = NewContainer(registerSender: false);
        await using var scope = container.CreateScope();

        // The port is resolved only after a handler exists for the event type, and before
        // any of them runs: the exact original ordering.
        var ex = await Assert
            .That(async () =>
                await PublishAsync(scope, Guid.CreateVersion7(), 1ul, new BridgeProbeEvent(1))
            )
            .Throws<InvalidOperationException>();

        await Assert
            .That(ex!.Message)
            .IsEqualTo(
                "ICommandSender is not registered — call AddPicoActor() before AddPicoMediator()."
            );
    }

    /// <summary>
    /// TryGetServices returning false is a SILENT return, not an exception: an event type
    /// with no subscriber must be swallowed. The sender is deliberately UNREGISTERED, so a
    /// bridge that resolved the port before consulting the handler set would throw the
    /// ICommandSender message instead — which pins the original guard order too.
    /// </summary>
    [Test]
    public async Task EventWithNoSubscribers_ReturnsSilently_WithoutConsultingTheContainer()
    {
        await using var container = NewContainer(registerSender: false);
        await using var scope = container.CreateScope();

        // The bridge under observation is a REAL generated one, wrapped in a scope that
        // records port lookups. "Silent" has to mean silent: a delivery that resolved a
        // sender for an event nobody subscribes to would already have failed (the port is
        // unregistered here and GetService throws), and one that scanned the container for
        // subscribers would still be doing the wrong work.
        BridgeRecordingScope.SenderLookups = 0;
        var bridge = new EnvelopeSubscriberBridge<UnsubscribedProbeEvent>(
            new BridgeRecordingScope(scope)
        );

        await bridge.Handle(
            new DomainEventEnvelope(Guid.CreateVersion7(), 1ul, new UnsubscribedProbeEvent()),
            CancellationToken.None
        );

        await Assert.That(BridgeRecordingScope.SenderLookups).IsEqualTo(0);
    }

    /// <summary>
    /// The <c>is</c> narrowing: every bridge sees the transport envelope, and only the one
    /// whose event type matches may run a handler. BridgeBoomEvent is published while the
    /// Probe handlers are armed — they must stay untouched.
    /// </summary>
    [Test]
    public async Task EventOfAnotherType_IsIgnoredByEveryOtherBridge()
    {
        BridgeProbeHandler.Received.Clear();
        BridgeProbeAuditHandler.Received.Clear();

        await using var container = NewContainer(registerSender: true);
        await using var scope = container.CreateScope();

        // The Boom handlers throw on their own type; that AggregateException is the boom
        // bridge doing its job, so it is expected here and irrelevant to this assertion.
        try
        {
            await PublishAsync(scope, Guid.CreateVersion7(), 1ul, new BridgeBoomEvent());
        }
        catch (AggregateException) { }

        await Assert.That(BridgeProbeHandler.Received.Count).IsEqualTo(0);
        await Assert.That(BridgeProbeAuditHandler.Received.Count).IsEqualTo(0);
    }

    /// <summary>
    /// <c>ConfigureAwait(false)</c> on the handler call. The probe handler is ASYNC and returns
    /// an incomplete ValueTask, so the bridge's own continuation has to be scheduled — with
    /// <c>ConfigureAwait(false)</c> onto the thread pool, without it back onto the caller's
    /// <see cref="SynchronizationContext"/>. Any posted callback is therefore a captured
    /// context, which is precisely what a UI/legacy host would feel.
    /// </summary>
    [Test]
    public async Task IncompleteHandler_IsResumedOffTheCallersSynchronizationContext()
    {
        // Everything that could post a continuation of ITS OWN (scope disposal, this test's
        // own awaits) stays outside the measurement window: only the bridge's delivery runs
        // under the counting context, so a posted callback can only be the bridge's.
        await using var container = NewContainer(registerSender: true);
        await using var scope = container.CreateScope();

        BridgeSlowHandler.Delivered = 0;
        var sc = new CountingContext();
        var before = SynchronizationContext.Current;
        int delivered;
        int posted;
        try
        {
            SynchronizationContext.SetSynchronizationContext(sc);

            // ConfigureAwait(false) on this await too: the TEST's continuation must not be
            // what posts to the context the bridge is being measured against.
            await PublishAsync(scope, Guid.CreateVersion7(), 1ul, new BridgeSlowEvent())
                .ConfigureAwait(false);

            delivered = BridgeSlowHandler.Delivered;
            posted = sc.PostCount;
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(before);
        }

        await Assert.That(delivered).IsEqualTo(1);
        await Assert.That(posted).IsEqualTo(0);
    }

    /// <summary>Counts captures: nothing should ever be posted to it.</summary>
    private sealed class CountingContext : SynchronizationContext
    {
        private int _postCount;

        public int PostCount => Volatile.Read(ref _postCount);

        public override void Post(SendOrPostCallback d, object? state)
        {
            Interlocked.Increment(ref _postCount);
            base.Post(d, state);
        }
    }
}

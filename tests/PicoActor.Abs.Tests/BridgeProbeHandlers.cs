using PicoDI.Abs;

namespace PicoActor.Abs.Tests;

// The handlers below are REAL declarations in this assembly, so PicoActor.Gen emits the
// registrations for them into PicoActor.Abs.Tests. The container-based behavior tests
// therefore exercise emitted code end to end — not a mirror of it.

internal sealed record BridgeProbeEvent(int Value) : IDomainEvent;

internal sealed record BridgeBoomEvent : IDomainEvent;

internal sealed record BridgeSlowEvent : IDomainEvent;

internal sealed class BridgeProbeHandler : IDomainEventSubscriber<BridgeProbeEvent>
{
    public static readonly List<DomainEventEnvelope<BridgeProbeEvent>> Received = [];

    public ValueTask Handle(
        DomainEventEnvelope<BridgeProbeEvent> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    )
    {
        Received.Add(envelope);
        return default;
    }
}

internal sealed class BridgeProbeAuditHandler : IDomainEventSubscriber<BridgeProbeEvent>
{
    public static readonly List<DomainEventEnvelope<BridgeProbeEvent>> Received = [];

    public ValueTask Handle(
        DomainEventEnvelope<BridgeProbeEvent> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    )
    {
        Received.Add(envelope);
        return default;
    }
}

// Both throw: one delivery must surface BOTH failures in a single AggregateException.
internal sealed class BridgeBoomHandler : IDomainEventSubscriber<BridgeBoomEvent>
{
    public ValueTask Handle(
        DomainEventEnvelope<BridgeBoomEvent> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    ) => throw new InvalidOperationException("bridge-boom-1");
}

internal sealed class BridgeBoomAuditHandler : IDomainEventSubscriber<BridgeBoomEvent>
{
    public ValueTask Handle(
        DomainEventEnvelope<BridgeBoomEvent> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    ) => throw new InvalidOperationException("bridge-boom-2");
}

// An ASYNC handler that returns an INCOMPLETE ValueTask, so its awaiter in the bridge actually
// yields and the bridge's own continuation has to be scheduled. That continuation is where
// ConfigureAwait(false) shows up: the bridge must resume it on the thread pool, never by
// posting to the caller's SynchronizationContext.
internal sealed class BridgeSlowHandler : IDomainEventSubscriber<BridgeSlowEvent>
{
    public static int Delivered;

    public async ValueTask Handle(
        DomainEventEnvelope<BridgeSlowEvent> envelope,
        ICommandSender sender,
        CancellationToken ct = default
    )
    {
        Interlocked.Increment(ref Delivered);
        await Task.Delay(20).ConfigureAwait(false);
    }
}

// Records every resolution attempt for its type. The bridge must NOT reach for the port on a
// path that resolves no sender at all: an event nobody subscribes to has to be swallowed
// before the DI library is consulted (there it would throw, see EnvelopeBridgeBehaviorTests).
internal sealed class BridgeRecordingScope(ISvcScope inner) : ISvcScope
{
    public static int SenderLookups;

    public object GetService(Type serviceType)
    {
        Note(serviceType);
        return inner.GetService(serviceType);
    }

    public bool TryGetService(Type serviceType, out object service)
    {
        Note(serviceType);
        return inner.TryGetService(serviceType, out service!);
    }

    public bool TryGetServices(Type serviceType, out IReadOnlyList<object> services)
    {
        Note(serviceType);
        return inner.TryGetServices(serviceType, out services!);
    }

    public IReadOnlyList<object> GetServices(Type serviceType)
    {
        Note(serviceType);
        return inner.GetServices(serviceType);
    }

    public ISvcScope CreateScope() => this;

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static void Note(Type serviceType)
    {
        if (serviceType == typeof(ICommandSender))
            Interlocked.Increment(ref SenderLookups);
    }
}

internal sealed class BridgeNoopSender : ICommandSender
{
    public void Send(Guid actorId, ICommand command) { }

    public ValueTask<TResult> AskAsync<TResult>(Guid actorId, ICommand command) => default;

    public ValueTask<SagaExecution<TResult>> ExecuteSaga<TSaga, TResult>(ICommand command)
        where TSaga : SagaActor => default;
}

// Declared, never subscribed: pins the silent-return path (TryGetServices → false).
internal sealed record UnsubscribedProbeEvent : IDomainEvent;

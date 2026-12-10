namespace PicoActor.Abs;

/// <summary>
/// The per-event-type DELIVERY, and the public entry points the generated code calls.
/// <para>
/// What moved, and why. This file used to be one thing: an
/// <see cref="ISubscriber{T}"/> of <see cref="DomainEventEnvelope"/> per event type,
/// registered once per event type, so that ONE publish called N subscribers and N-1 of them
/// did nothing but <c>if (envelope.Event is not TEvent e) return;</c>. Measured at N=32:
/// 1.598 us of a 2.640 us publish — 60 % — was that scan. The scan is now a compile-time
/// <c>switch</c> in the consumer's own generated assembly: ONE
/// <see cref="ISubscriber{T}"/> of <see cref="DomainEventEnvelope"/> per ASSEMBLY, whose
/// <c>Handle</c> switches over the closed event types and calls
/// <see cref="Deliver{TEvent}"/> for the one that matched. The numbers are in
/// <c>docs/perf/dispatch-o1.md</c>.
/// </para>
/// <para>
/// Both registration shapes still exist, and that is deliberate rather than leftover:
/// <see cref="RegisterSubscriberBridge{TEvent}"/> is a PUBLIC, shipped entry point, and a
/// consumer that wires a bridge by hand must keep working. Removing it would be a breaking
/// public-API change for a performance fix; the generated code simply stopped using it.
/// </para>
/// <para>
/// Delivery rules, all of them load-bearing:
/// <list type="bullet">
/// <item>an envelope whose <see cref="DomainEventEnvelope.Event"/> is not the requested
/// <c>TEvent</c> is silently ignored by the manual bridge; the generated dispatcher has already
/// matched the type, so <see cref="Deliver{TEvent}"/> takes the narrowed value;</item>
/// <item>no subscriber for the type ⇒ silent return, not an exception;</item>
/// <item>no <see cref="ICommandSender"/> ⇒ <see cref="InvalidOperationException"/> naming the
/// missing call, rather than passing null into a handler;</item>
/// <item>every handler runs even when an earlier one threw, and ALL failures surface as one
/// <see cref="AggregateException"/>.</item>
/// </list>
/// </para>
/// </summary>
public static class EnvelopeSubscriberBridges
{
    /// <summary>
    /// Deliver <paramref name="e"/> to every <see cref="IDomainEventSubscriber{TEvent}"/>
    /// registered in <paramref name="scope"/>.
    /// <para>
    /// THE generated dispatcher calls this, once per publish, with the event type its
    /// <c>switch</c> matched — the runtime type test therefore happens once, in generated
    /// code, instead of N times across N bridges. The generic argument is always a closed,
    /// compile-time type (a <c>case</c> arm's pattern variable), never a reflected one: AOT
    /// resolves it.
    /// </para>
    /// <para>
    /// Public because the caller lives in the CONSUMER's assembly, which cannot see an
    /// <c>internal</c> member of this package. It takes the already-narrowed
    /// <paramref name="e"/> as well as the transport envelope, so no cast back to
    /// <see cref="IDomainEvent"/> is needed to rebuild the typed envelope.
    /// </para>
    /// </summary>
    public static async ValueTask Deliver<TEvent>(
        ISvcScope scope,
        DomainEventEnvelope envelope,
        TEvent e,
        CancellationToken ct
    )
        where TEvent : IDomainEvent
    {
        // TryGetServices, not GetServices + a cast: a type with no subscriber is a no-op, not
        // a PicoDiException. `typeof(TEvent)` on a closed generic is a token lookup, not
        // reflection — and it is the same key the generated `Reg<T>` registered.
        if (!scope.TryGetServices(typeof(IDomainEventSubscriber<TEvent>), out var rawHandlers))
            return;

        // TryGetService, not GetService + `as ... ?? throw`: PicoDI's GetService THROWS
        // PicoDiException for an unregistered type, so the `?? throw` was unreachable and
        // consumers got the DI library's message instead of this actionable one. Same moment,
        // same "fail loudly instead of passing null into a handler", now with the message the
        // bridge promises.
        var sender =
            scope.TryGetService(typeof(ICommandSender), out var rawSender)
            && rawSender is ICommandSender commandSender
                ? commandSender
                : throw new InvalidOperationException(
                    "ICommandSender is not registered — call AddPicoActor() before AddPicoMediator()."
                );

        var typed = new DomainEventEnvelope<TEvent>(envelope.ActorId, envelope.Version, e);
        List<Exception>? exceptions = null;
        foreach (var raw in rawHandlers!)
        {
            try
            {
                await ((IDomainEventSubscriber<TEvent>)raw)
                    .Handle(typed, sender, ct)
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // ACCUMULATE, never re-initialize: one failing handler must not hide the
                // failure of the next one. (`??= []` is the C# 12 collection expression, and
                // this file ships in the LIBRARY, compiled by PicoActor.Abs — not by the
                // consumer — so no consumer LangVersion floor applies here.)
                exceptions ??= [];
                exceptions.Add(ex);
            }
        }

        if (exceptions is { Count: > 0 })
            throw new AggregateException(exceptions);
    }

    /// <summary>
    /// Register a bridge for <typeparamref name="TEvent"/> in <paramref name="container"/> —
    /// one <see cref="ISubscriber{T}"/> of <see cref="DomainEventEnvelope"/> PER EVENT TYPE,
    /// which is the shape the generated dispatcher replaced.
    /// <para>
    /// It exists because <see cref="EnvelopeSubscriberBridge{TEvent}"/> is INTERNAL. A
    /// generated (or hand-written) registration is compiled in the consumer's assembly, which
    /// cannot name an internal type of this package; passing the closed type as a generic
    /// argument to this <c>public</c> method gives it a way to register the bridge without ever
    /// naming it. The type argument is a closed generic (a closed <c>typeof</c> type), never
    /// reflected, so AOT still resolves it.
    /// </para>
    /// <para>
    /// Cost, stated so nobody reaches for it by accident: every registration made here is called
    /// on EVERY publish and returns immediately for the N-1 event types that do not match. That
    /// is exactly the 60 % this lane deleted; PicoActor.Gen no longer emits these.
    /// </para>
    /// </summary>
    public static void RegisterSubscriberBridge<TEvent>(ISvcContainer container)
        where TEvent : IDomainEvent
    {
        ArgumentNullException.ThrowIfNull(container);
        container.Register(
            SvcDescriptor.Create(
                typeof(ISubscriber<DomainEventEnvelope>),
                static scope => new EnvelopeSubscriberBridge<TEvent>(scope),
                SvcLifetime.Transient
            )
        );
    }
}

/// <summary>
/// The MANUAL registration path: one transport subscriber per event type, which narrows
/// <see cref="DomainEventEnvelope"/> to <typeparamref name="TEvent"/> and delegates to
/// <see cref="EnvelopeSubscriberBridges.Deliver{TEvent}"/>.
/// <para>
/// INTERNAL, and that is the point: the type is not part of this package's public surface.
/// <see cref="EnvelopeSubscriberBridges.RegisterSubscriberBridge{TEvent}"/> is the public way
/// in, so nothing here can widen the surface by accident.
/// </para>
/// <para>
/// The type parameter carries the SAME constraint as
/// <see cref="IDomainEventSubscriber{TEvent}"/> and nothing more. Adding <c>class</c> here
/// would look harmless and would reject a struct event a consumer is entitled to declare
/// (nothing in the framework constrains events to reference types), turning a refactor into a
/// silent capability removal — CS0452 inside generated code, which the consumer cannot see.
/// </para>
/// </summary>
internal sealed class EnvelopeSubscriberBridge<TEvent>(ISvcScope scope)
    : ISubscriber<DomainEventEnvelope>
    where TEvent : IDomainEvent
{
    private readonly ISvcScope _scope = scope;

    public async ValueTask Handle(DomainEventEnvelope envelope, CancellationToken ct)
    {
        // The `is` test — and therefore is-a polymorphism on the manual path — lives only
        // here now. The generated dispatcher gets the same effect from its `switch`, which
        // orders the most specific subscribed type first; see docs/perf/dispatch-o1.md §5 for
        // the one case the switch narrows.
        if (envelope.Event is not TEvent e)
            return;

        await EnvelopeSubscriberBridges.Deliver(_scope, envelope, e, ct).ConfigureAwait(false);
    }
}

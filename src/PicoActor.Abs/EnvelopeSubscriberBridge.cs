namespace PicoActor.Abs;

/// <summary>
/// The one envelope bridge: it narrows the transport
/// <see cref="DomainEventEnvelope"/> to <typeparamref name="TEvent"/> and delivers the typed
/// envelope to every <see cref="IDomainEventSubscriber{TEvent}"/> registered for it.
/// <para>
/// It used to be emitted PER EVENT TYPE by PicoActor.Gen: 36 lines, byte-identical apart from
/// the type name, plus a 5-line registration, in every consumer assembly. The body is
/// identical because the shape is generic, so it lives here once and the generator now emits
/// a single registration per event type naming this closed generic type — no reflection, no
/// <c>MakeGenericType</c>, so AOT stays safe.
/// </para>
/// <para>
/// INTERNAL, and that is the point: the type is not part of this package's public surface.
/// The registration that names it is emitted into the CONSUMER's assembly, which cannot see an
/// internal type — so the registration lives here too, in
/// <see cref="RegisterSubscriberBridges"/>, and the generated code only passes the closed type
/// as a generic argument to that method. The public surface therefore stays exactly what it was
/// before this type existed.
/// </para>
/// <para>
/// The type parameter carries the SAME constraint as
/// <see cref="IDomainEventSubscriber{TEvent}"/> and nothing more. Adding <c>class</c> here
/// would look harmless and would reject a struct event a consumer is entitled to declare
/// (nothing in the framework constrains events to reference types), turning a refactor into a
/// silent capability removal — CS0452 inside generated code, which the consumer cannot see.
/// </para>
/// <para>
/// Delivery rules, all of them load-bearing:
/// <list type="bullet">
/// <item>an envelope whose <see cref="DomainEventEnvelope.Event"/> is not
/// <typeparamref name="TEvent"/> is silently ignored (one transport envelope is published to
/// every bridge);</item>
/// <item>no subscriber for the type ⇒ silent return, not an exception;</item>
/// <item>no <see cref="ICommandSender"/> ⇒ <see cref="InvalidOperationException"/> naming the
/// missing call, rather than passing null into a handler;</item>
/// <item>every handler runs even when an earlier one threw, and ALL failures surface as one
/// <see cref="AggregateException"/>.</item>
/// </list>
/// </para>
/// </summary>
internal sealed class EnvelopeSubscriberBridge<TEvent>(ISvcScope scope)
    : ISubscriber<DomainEventEnvelope>
    where TEvent : IDomainEvent
{
    /// <summary>The typed subscriber registrations this bridge delivers to.</summary>
    private static readonly Type SubscriberType = typeof(IDomainEventSubscriber<TEvent>);

    private readonly ISvcScope _scope = scope;

    public async ValueTask Handle(DomainEventEnvelope envelope, CancellationToken ct)
    {
        if (envelope.Event is not TEvent e)
            return;

        if (!_scope.TryGetServices(SubscriberType, out var rawHandlers))
            return;

        // TryGetService, not GetService + `as ... ?? throw`: PicoDI's GetService THROWS
        // PicoDiException for an unregistered type, so the `?? throw` was unreachable and
        // consumers got the DI library's message instead of this actionable one. Same moment,
        // same "fail loudly instead of passing null into a handler", now with the message the
        // bridge promises.
        var sender =
            _scope.TryGetService(typeof(ICommandSender), out var rawSender)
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
}

/// <summary>
/// The public entry point the generated code calls once per distinct event type: it registers the
/// bridge for <typeparamref name="TEvent"/> as an
/// <see cref="ISubscriber{T}"/> of <see cref="DomainEventEnvelope"/>.
/// <para>
/// It exists because <see cref="EnvelopeSubscriberBridge{TEvent}"/> is INTERNAL. The generated
/// registration is compiled in the consumer's assembly, which cannot name an internal type of this
/// package; passing the closed type as a generic argument to this <c>public</c> method gives it a
/// way to register the bridge without ever naming it. The type argument is written by the
/// generator as a closed generic (<c>typeof</c> style), never reflected, so AOT still resolves it.
/// </para>
/// <para>
/// One line per event type in the generated file — that is the entire generated-code footprint of
/// the envelope bridge.
/// </para>
/// </summary>
public static class EnvelopeSubscriberBridges
{
    /// <summary>Register the bridge for <typeparamref name="TEvent"/> in <paramref name="container"/>.</summary>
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

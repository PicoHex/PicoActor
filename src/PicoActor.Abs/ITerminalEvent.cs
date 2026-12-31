namespace PicoActor.Abs;

/// <summary>
/// Marks an event type as the TECHNICAL TERMINAL of its stream: once it is applied the stream is
/// over — no further command may run (they would append past the end), no further event may be
/// raised, and a rebuild of that stream never resurrects the actor.
/// <para>
/// Declaring terminality is the whole opt-in: an <see cref="EventSourcedActor"/> subclass that
/// raises no terminal event behaves exactly as it always did. A static rule is this marker
/// (<c>public sealed record MyEnded : IEvent, ITerminalEvent;</c> — zero code in the actor); a
/// CONDITIONAL rule (an event that ends some streams and not others) is
/// <see cref="EventSourcedActor.IsTerminalEvent"/> overridden on the actor.
/// </para>
/// <para>
/// This interface says NOTHING about what to do after the end (archiving, compaction, a projection
/// of finished streams) — that is the application's. The stream's own last event is how a sweep
/// tells a terminal stream from a live one, and the application asks the framework's predicate
/// instead of hand-checking types: <see cref="IActorSystem.IsTerminalEvent{T}(IEvent)"/> (or its
/// <see cref="Type"/> overload) covers BOTH this marker and a conditional
/// <see cref="EventSourcedActor.IsTerminalEvent"/> override, without rebuilding the actor and
/// without stream I/O (<c>system.IsTerminalEvent&lt;SessionActor&gt;(lastEvent)</c>). The framework
/// owns only the mechanism: refuse, stop, do not resurrect.
/// </para>
/// <para>
/// <b>The framework does not decide WHICH streams to archive; it owns the gate and the move when a
/// store declares the capability.</b> A store may implement
/// <see cref="IArchivedStreamStore"/> (optional, declared by the store itself);
/// <see cref="IActorSystem.TryArchiveAsync{T}(Guid)"/> reads the stream's last event
/// (<see cref="IEventLogTailReader"/>) and asks this predicate BEFORE moving anything, so only a
/// terminal stream can be archived. <see cref="IEventStore.LoadAsync"/> keeps its old answer — an
/// archived stream loads as absent/empty — and <see cref="IActorSystem.GetAsync{T}(Guid)"/> refuses to
/// resurrect it. Retention, deletion and compaction remain the application's policy.
/// </para>
/// </summary>
public interface ITerminalEvent { }

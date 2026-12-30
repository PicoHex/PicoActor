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
/// of finished streams) — that is the application's, and the stream's own last event is how a sweep
/// tells a terminal stream from a live one (<c>last event is ITerminalEvent</c>). The framework owns
/// only the mechanism: refuse, stop, do not resurrect.
/// </para>
/// <para>
/// <b>The framework does not relocate a stream, and it does not know when one has been relocated.</b>
/// A store whose stream was moved out of its root answers <c>LoadAsync</c> with an empty stream, so a
/// relocated terminal stream reads as "absent" — an application that archives must keep its own
/// answer to "this stream exists, and it is finished" (and must refuse a rebuild of it).
/// </para>
/// </summary>
public interface ITerminalEvent { }

using PicoActor.Abs;
using PicoSerDe.Core;

namespace PicoActor.TestSupport;

/// <summary>
/// The polymorphic seed every store conformance suite reuses.
/// <para>
/// The registration form is fixed: <see cref="ConformanceEvent"/> carries
/// <c>[PicoDerivedType]</c> for each concrete event and NOTHING else — no
/// <c>[PicoSerializable]</c> on the base, no <c>[PicoPolymorphic]</c> (the discriminator
/// property name is irrelevant to a store). That is the ONLY form a durable store can rely on:
/// PicoJetson's generator ignores type parameters, so the serializer is generated in the
/// assembly that declares the base, and a derived type that carries only
/// <c>[PicoSerializable]</c> registers itself — never the base — and fails on the first write.
/// </para>
/// </summary>
[PicoDerivedType(typeof(SSnapshotAdded), "ss-added")]
[PicoDerivedType(typeof(SSnapshotEnded), "ss-ended")]
public abstract record ConformanceEvent : IEvent;

/// <summary>
/// The one concrete conformance event: a delta, so value equality lets an assertion compare a
/// deserialized event with the instance that was appended. The name is load-bearing —
/// <c>RebuildReaderPathTests</c> looks an aggregate up by <c>nameof(SSnapshotAdded)</c>.
/// </summary>
public sealed record SSnapshotAdded(int Delta) : ConformanceEvent;

/// <summary>
/// The terminal conformance event: a stream whose LAST event is this one is a finished stream. The
/// archive conformance suite seeds terminal streams with it and asks the framework's predicate
/// (<see cref="IActorSystem.IsTerminalEvent{T}(IEvent)"/>) about it.
/// </summary>
public sealed record SSnapshotEnded(string Reason) : ConformanceEvent, ITerminalEvent;

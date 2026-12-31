namespace PicoActor.Abs;

/// <summary>
/// Event stream persistence contract. Append-only with optimistic concurrency.
/// Defined in Abs because EventSourcedActor.ProcessAsync needs it — persistence
/// is part of the actor lifecycle, not an external concern.
/// </summary>
public interface IEventStore
{
    /// <summary>
    /// Append events to an actor's event stream.
    /// <paramref name="expectedVersion"/> is the version before these events —
    /// used for optimistic concurrency control. Implementations should throw
    /// ConcurrencyException if the stream has diverged.
    /// Returns the new version after append.
    /// <para>
    /// Version model (required): every event occupies exactly one version and streams are
    /// numbered sequentially from 1 — i.e. version ≡ event count — for an UNCOMPACTED stream. A store
    /// that declares <see cref="ICompactedEventStore"/> continues ABSOLUTE numbering above the hot
    /// stream's BaseVersion; <paramref name="expectedVersion"/> is the absolute version of the last
    /// event (the same number <see cref="IEventCursor.End"/> reports), and the returned value is the
    /// absolute version of the last appended event. The framework derives its expected version from
    /// the in-memory event count and ignores the returned value, while <c>ReplayEvents</c> restores
    /// Version from the event count; a store that numbers events differently silently corrupts
    /// recovery.
    /// </para>
    /// </summary>
    ValueTask<ulong> AppendAsync(Guid actorId, ulong expectedVersion, IReadOnlyList<IEvent> events);

    /// <summary>
    /// Load the HOT events for an actor, ordered by version ascending.
    /// Returns an empty list if the stream does not exist.
    /// <para>
    /// A store that declares <see cref="ICompactedEventStore"/> returns the HOT SLICE only: events
    /// with absolute versions <c>BaseVersion+1 .. EndVersion</c> (never the archived segments). Pair
    /// <see cref="LoadAsync"/> with the compaction capability's <c>LoadSliceAsync</c> when the base
    /// version is needed, or <c>LoadFullHistoryAsync</c> for versions from 1. On an uncompacted
    /// stream <c>BaseVersion == 0</c> and the list is the whole stream from version 1.
    /// </para>
    /// <para>
    /// The returned list MAY be a lazy, index-addressed view — a file store can deserialize
    /// an element only when it is read. Consumers therefore use <c>Count</c> and the indexer
    /// and must not assume eager materialization: the snapshot-accelerated rebuild only reads
    /// the events after the snapshot, so a lazy store pays for the tail and nothing else.
    /// </para>
    /// </summary>
    ValueTask<IReadOnlyList<IEvent>> LoadAsync(Guid actorId);

    /// <summary>
    /// Read only the FIRST event a stream still HOLDS, without parsing the remaining lines. Recovery
    /// enumeration (<see cref="IActorSystem.FindAggregateIds"/>) uses this instead of
    /// <see cref="LoadAsync"/> so cost stays O(aggregates), not O(total events). Returns null when
    /// the stream does not exist or yields no deserializable event.
    /// <para>
    /// On a compacted stream the earliest event still held wins: version 1 from the first retained
    /// segment while it covers version 1 (a segment with <c>FromVersion == 0</c>), otherwise the hot
    /// slice's first event (version <c>BaseVersion+1</c>) — retention deleting the prefix is what
    /// moves the answer. An uncompacted stream answers version 1, exactly as before.
    /// </para>
    /// </summary>
    ValueTask<IEvent?> PeekFirstAsync(Guid actorId);
}

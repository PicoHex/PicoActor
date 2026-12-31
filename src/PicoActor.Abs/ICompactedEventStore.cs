namespace PicoActor.Abs;

/// <summary>
/// Outcome of <see cref="ICompactedEventStore.TryCompactAsync"/>. Semantic refusals are outcomes (nothing
/// was moved); I/O failures throw the store's normal exception (IOException / UnauthorizedAccessException).
/// </summary>
public enum CompactOutcome
{
    /// <summary>Snapshot-covered prefix was cut into a new immutable segment; base advanced to atVersion.</summary>
    Compacted = 0,

    /// <summary>The requested atVersion is already at or below the stream's current base; nothing to do.</summary>
    AlreadyCompacted = 1,

    /// <summary>No hot stream exists for the id (never existed, or it is archived).</summary>
    NotFound = 2,

    /// <summary>No durable, decodable snapshot exists for the id (so nothing may be cut).</summary>
    NoSnapshot = 3,

    /// <summary>A durable snapshot exists, but its Version is not atVersion.</summary>
    SnapshotMismatch = 4,

    /// <summary>atVersion is past the stream's end (snapshot newer than stream / rollback shape).</summary>
    VersionOutOfRange = 5,
}

/// <summary>
/// A contiguous run of events anchored in absolute versions.
/// Invariant: <c>EndVersion == BaseVersion + (ulong)Events.Count</c>; <c>Events[i]</c> has version
/// <c>BaseVersion + 1 + i</c>.
/// </summary>
/// <param name="BaseVersion">The versions at or below this value are NOT in <paramref name="Events"/>.</param>
/// <param name="EndVersion">The absolute version of the last event in the slice (BaseVersion when empty).</param>
/// <param name="Events">The events of versions <c>BaseVersion + 1 .. EndVersion</c>, ascending.</param>
public sealed record EventStreamSlice(
    ulong BaseVersion,
    ulong EndVersion,
    IReadOnlyList<IEvent> Events
);

/// <summary>
/// One immutable archived segment. It covers versions (<see cref="FromVersion"/>, <see cref="ToVersion"/>]
/// — exclusive lower, inclusive upper. Consecutive retained segments satisfy
/// <c>Segments[n].ToVersion == Segments[n+1].FromVersion</c>, and a segment holds exactly
/// <c>ToVersion - FromVersion</c> events. The on-disk file name is derived from <see cref="Ordinal"/>.
/// </summary>
/// <param name="ActorId">The stream's aggregate id.</param>
/// <param name="Ordinal">1-based cut ordinal (increasing; retention may delete the oldest entries).</param>
/// <param name="FromVersion">The base version before the cut (exclusive lower bound).</param>
/// <param name="ToVersion">The base version after the cut (inclusive upper bound).</param>
public sealed record StreamSegment(Guid ActorId, int Ordinal, ulong FromVersion, ulong ToVersion);

/// <summary>
/// OPTIONAL capability of an <see cref="IEventStore"/>: bounded history by moving a snapshot-covered
/// prefix out of the hot stream into immutable archive segments, and continuing absolute version
/// numbering above the persisted BaseVersion. Discovered like every capability:
/// <c>store is ICompactedEventStore</c>. A store that does not declare it keeps today's behaviour
/// byte-for-byte (<c>base == 0</c>, <c>version == count</c>).
/// <para>
/// Requires <see cref="IEventStoreSnapshot"/> on the same instance: a durable snapshot at
/// <c>atVersion</c> is a precondition for a cut. The snapshot is never rewritten or deleted by a cut;
/// losing it does not lose history while retained segments plus the hot stream still cover version 1
/// (<see cref="LoadFullHistoryAsync"/>). Retention may delete that prefix (<see cref="TryDeleteSegmentAsync"/>),
/// and then a missing snapshot is a real history gap — the escape door throws instead of returning a
/// partial aggregate.
/// </para>
/// <para>
/// READ PORT SEMANTICS. <see cref="IEventStore.LoadAsync"/>, <see cref="IEventLogReader"/>,
/// <see cref="IEventLogTailReader"/> and <see cref="IEventLogOffsetReader"/> see the HOT SLICE only:
/// their <c>End</c>/<c>CurrentVersion</c>/versions are ABSOLUTE (the first hot event is
/// <c>BaseVersion + 1</c>), and a <c>fromVersion</c> at or below the base skips the archived prefix.
/// Cross-segment reads go through <see cref="LoadFullHistoryAsync"/> or <see cref="ReadSegmentAsync"/>.
/// </para>
/// <para>
/// VERSION COMPATIBILITY. A compacted hot stream carries a <c>#!PASTREAM/1 base=… kind=…</c> header line
/// that keeps the base switch atomic with the prefix removal. Releases before this capability read that
/// line as an event line and fail loudly (never silently misnumber); upgrade before compacting, or
/// downgrade only after restoring the stream (documented in the release notes).
/// </para>
/// <para>
/// POLICY. The framework ships the MECHANISM only: when to cut (threshold/schedule), which streams may be
/// compacted (e.g. only those with no downstream projection consumer) and the retention policy are the
/// application's. <c>IActorSystem</c> adds no member for it — applications call the store capability
/// directly.
/// </para>
/// </summary>
public interface ICompactedEventStore
{
    /// <summary>
    /// The hot stream's BaseVersion: versions &lt;= this value are archived, the first hot event is
    /// BaseVersion + 1. 0 when never compacted / legacy stream / no stream / archived.
    /// </summary>
    ValueTask<ulong> GetBaseVersionAsync(Guid actorId, CancellationToken ct = default);

    /// <summary>
    /// One consistent observation of (BaseVersion, hot events, EndVersion) under the per-stream gate.
    /// <see langword="null"/> when no hot stream exists; an existing header-only stream answers a slice
    /// with <c>Events == []</c> and <c>BaseVersion == EndVersion</c>. Events are versions
    /// <c>BaseVersion+1 .. EndVersion</c> (the same set <see cref="IEventStore.LoadAsync"/> returns, with
    /// the base carried alongside).
    /// </summary>
    ValueTask<EventStreamSlice?> LoadSliceAsync(Guid actorId, CancellationToken ct = default);

    /// <summary>
    /// Escape-door &amp; conformance read: the full logical history from version 1 to EndVersion merged
    /// from retained archive segments and the hot slice in ONE consistent observation (per-stream gate).
    /// Returns <see langword="null"/> when there is no stream. Throws
    /// <see cref="InvalidOperationException"/> when retention deleted the prefix needed to reach version 1
    /// (a history gap) — never returns a partial history as if it were full.
    /// For an uncompacted stream this is the hot stream from version 1 (<c>BaseVersion == 0</c>); the
    /// answer always has <c>BaseVersion == 0</c> and <c>EndVersion == (ulong)Events.Count</c>.
    /// </summary>
    ValueTask<EventStreamSlice?> LoadFullHistoryAsync(Guid actorId, CancellationToken ct = default);

    /// <summary>
    /// Cut the prefix (BaseVersion, atVersion] into a new immutable segment and advance the base to
    /// atVersion, per the crash order snapshot -&gt; segment -&gt; manifest -&gt; hot rewrite. Serialized
    /// with appends, snapshot saves, archive/restore and other cuts for the same actor by the per-stream
    /// gate. <c>atVersion == 0</c> throws <see cref="ArgumentOutOfRangeException"/>. Semantic refusals
    /// move nothing (<see cref="CompactOutcome"/>).
    /// </summary>
    ValueTask<CompactOutcome> TryCompactAsync(
        Guid actorId,
        ulong atVersion,
        CancellationToken ct = default
    );

    /// <summary>The manifest's retained segments, ordinal ascending. Empty when no manifest.</summary>
    ValueTask<IReadOnlyList<StreamSegment>> ListSegmentsAsync(
        Guid actorId,
        CancellationToken ct = default
    );

    /// <summary>
    /// Read one segment's events (versions FromVersion+1 .. ToVersion, ascending) after verifying the
    /// segment header against the manifest entry. <see langword="null"/> when the manifest lists no such
    /// ordinal. Throws <see cref="InvalidOperationException"/> when the manifest lists it but the
    /// file/header/count disagrees, and the store's normal exceptions for undecodable event lines.
    /// </summary>
    ValueTask<IReadOnlyList<IEvent>?> ReadSegmentAsync(
        Guid actorId,
        int ordinal,
        CancellationToken ct = default
    );

    /// <summary>
    /// Retention mechanism: delete ONE whole segment. Only the OLDEST retained segment (lowest ordinal)
    /// may be deleted, so retained segments stay contiguous and non-overlapping; returns
    /// <see langword="false"/> otherwise (no manifest entry, ordinal missing, or not oldest). The manifest
    /// is updated atomically BEFORE the file is removed; the hot stream, its BaseVersion and every
    /// snapshot are untouched.
    /// </summary>
    ValueTask<bool> TryDeleteSegmentAsync(
        Guid actorId,
        int ordinal,
        CancellationToken ct = default
    );
}

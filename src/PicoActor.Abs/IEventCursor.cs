namespace PicoActor.Abs;

/// <summary>
/// Forward-only read position over one actor's event stream, opened by
/// <see cref="IEventLogReader.OpenAsync"/>. A cursor is a READ SNAPSHOT taken at open: it
/// describes the stream as of that moment and never yields more than its <see cref="End"/>.
/// <para>
/// Versions are ABSOLUTE and strictly ascending by one (adjacent events differ by 1) — an
/// uncompacted stream is numbered from 1 so version ≡ position, while a stream whose store declares
/// <see cref="ICompactedEventStore"/> continues above the hot slice's BaseVersion, so the first event
/// a cursor produces can be <c>BaseVersion + 1</c> and <see cref="End"/> is the absolute end version.
/// A cursor opened at <c>V</c> (an absolute version) yields exactly the hot events with version in
/// <c>[max(V, BaseVersion+1), End]</c> while the stream is unchanged. If the stream is truncated or
/// rolled back while the cursor is open, the cursor MAY yield fewer events (best effort, never more):
/// callers that need a complete tail detect that with <see cref="End"/> instead of a per-event contract.
/// </para>
/// <para>
/// A cursor owns no domain state and is cheap to dispose; <see cref="System.IAsyncDisposable.DisposeAsync"/>
/// releases the underlying handle (a file handle, a lock, a snapshot array reference) and is
/// idempotent. Disposal does not invalidate an event that was already produced by
/// <see cref="MoveNextAsync"/>.
/// </para>
/// </summary>
public interface IEventCursor : IAsyncDisposable
{
    /// <summary>
    /// The stream's ABSOLUTE end version (the version of its last event; 0 for an empty/absent
    /// stream, or the BaseVersion of a header-only compacted stream) observed by the
    /// <see cref="IEventLogReader.OpenAsync"/> that created this cursor. It never changes for the
    /// cursor's lifetime and the cursor MUST NOT yield more events than this.
    /// <para>
    /// This is the single-observation anchor of the rebuild path: the rollback guard
    /// (<c>snapshot.Version &gt; End</c>), the "did the drain get the whole tail" check
    /// (<c>snapshot.Version + tail.Count == End</c>) and the reconstructed
    /// <see cref="IEventSourcedActor.Version"/> all come from this one value, so a rebuild never
    /// mixes two different observations of the stream.
    /// </para>
    /// <para>
    /// NOT EVERY CURSOR IS BORN FROM <see cref="IEventLogReader.OpenAsync"/>. A BYTE-POSITION cursor —
    /// the one <see cref="IEventLogReader.OpenAtOffsetAsync"/> hands out — numbers nothing ahead of its
    /// position, so it makes no observation of the stream's length at all and reports
    /// <see cref="ulong.MaxValue"/>: the explicit "not measured" sentinel, never a count. A caller of
    /// such a cursor must derive the length from the events it actually reads (the version it opened at
    /// plus the events it drained) and must not use <c>End</c> for a guard or a comparison.
    /// </para>
    /// </summary>
    ulong End { get; }

    /// <summary>
    /// The event produced by the last successful <see cref="MoveNextAsync"/> call.
    /// Throws <see cref="System.InvalidOperationException"/> only when no move has ever succeeded:
    /// before the first one, and after the cursor is exhausted.
    /// <para>
    /// A cancelled or failed move KEEPS the last successfully produced event readable — the failure
    /// belongs to the move attempt, not to what was already read (the same rule as disposal).
    /// </para>
    /// </summary>
    IEvent Current { get; }

    /// <summary>
    /// The ABSOLUTE version of <see cref="Current"/> (adjacent produced events differ by 1; on a
    /// compacted stream the first one is <c>max(fromVersion, BaseVersion+1)</c>). Throws
    /// <see cref="System.InvalidOperationException"/> exactly when
    /// <see cref="Current"/> does.
    /// </summary>
    ulong CurrentVersion { get; }

    /// <summary>
    /// Advance to the next event. Returns <c>false</c> once the cursor is exhausted, and stays
    /// <c>false</c> on every later call. A corrupt event throws the same exception the store's
    /// loader would raise for it — a cursor never silently skips a bad event.
    /// </summary>
    ValueTask<bool> MoveNextAsync(CancellationToken ct = default);
}

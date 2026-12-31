namespace PicoActor.Abs;

/// <summary>
/// The result of <see cref="IEventLogTailReader.ReadTailAsync"/>: the stream's ABSOLUTE end version
/// (<paramref name="End"/>) and its last HOT events, ascending by version.
/// </summary>
/// <param name="End">The stream's absolute end version (the version of the last event; 0 for an
/// empty uncompacted stream; the BaseVersion of a header-only compacted stream).</param>
/// <param name="Events">Up to <c>maxEvents</c> hot events, oldest first — the last ones of the hot slice.</param>
public sealed record EventLogTail(ulong End, IReadOnlyList<IEvent> Events);

/// <summary>
/// The result of <see cref="IEventLogTailReader.ReadRangeAsync"/>: the stream's absolute end version
/// (<paramref name="End"/>) and the requested version range's HOT events, ascending.
/// </summary>
/// <param name="End">The stream's absolute end version (the version of the last event; 0 for an
/// empty uncompacted stream; the BaseVersion of a header-only compacted stream).</param>
/// <param name="Events">The events of the requested range that exist in the hot slice, oldest first.</param>
public sealed record EventLogRange(ulong End, IReadOnlyList<IEvent> Events);

/// <summary>
/// Optional capability of an <see cref="IEventLogReader"/>: read the TAIL of a stream, or a VERSION
/// RANGE, without the cost following the length of the stream's HEAD.
/// <para>
/// Capability discovery is the same one runtime test the other capabilities use —
/// <c>store is IEventLogTailReader</c> — so a store that cannot do it cheaply simply does not declare
/// it, and no caller asks a question with a configured answer.
/// </para>
/// <para>
/// <see cref="IEventLogReader.OpenAsync"/> numbers the stream from its start: reaching version V costs a
/// pass over the bytes before V. That is the right price for a rebuild, which needs every line of the
/// tail, and the wrong one for a reader that wants "the last N events" or "events 1000..1200" of a
/// 48 MB stream. A tail reader answers those from the END of the file: a bounded byte walk backward
/// finds the last N lines, and the stream length comes from a small tail mark the append path writes
/// (version + byte length + a witness of the prefix it covers), falling back to a byte scan when no
/// mark can be believed — never to a wrong answer.
/// </para>
/// <para>
/// An absent stream answers <see langword="null"/>; an EXISTING empty stream answers a result with
/// <c>End == 0</c> and no events. Both members honour <paramref name="ct"/> between steps and throw the
/// store's usual exceptions for a misconfigured root, exactly like the other read members.
/// </para>
/// <para>
/// THE TAIL READER SERVES THE HOT SLICE ONLY. On a stream whose store declares
/// <see cref="ICompactedEventStore"/>, <see cref="EventLogTail.End"/> and <see cref="EventLogRange.End"/>
/// are the stream's ABSOLUTE end version, the events are versions
/// <c>max(requested, BaseVersion+1) .. End</c>, an archived range answers an EMPTY list (never an
/// error), and a header-only compacted stream answers <c>(BaseVersion, [])</c>. Archived history is
/// read through the compaction capability (<see cref="ICompactedEventStore.LoadFullHistoryAsync"/> or
/// <see cref="ICompactedEventStore.ReadSegmentAsync"/>), not through this port.
/// </para>
/// </summary>
public interface IEventLogTailReader
{
    /// <summary>
    /// The last <paramref name="maxEvents"/> HOT events of the stream (oldest first) and the stream's
    /// ABSOLUTE end version, without numbering the stream from its start. Does not cross archive
    /// segments: a header-only compacted stream answers <c>(BaseVersion, [])</c>.
    /// <para>
    /// <paramref name="maxEvents"/> must be positive (<see cref="ArgumentOutOfRangeException"/>
    /// otherwise). A value larger than the hot slice answers the whole hot slice.
    /// </para>
    /// </summary>
    ValueTask<EventLogTail?> ReadTailAsync(
        Guid actorId,
        int maxEvents,
        CancellationToken ct = default
    );

    /// <summary>
    /// The events with ABSOLUTE version in [<paramref name="fromVersion"/>, <paramref name="toVersion"/>]
    /// (inclusive), oldest first, from the HOT slice only, without numbering the stream from its start.
    /// <para>
    /// <paramref name="fromVersion"/> = 0 is invalid (<see cref="ArgumentOutOfRangeException"/>);
    /// <paramref name="toVersion"/> below <paramref name="fromVersion"/> or past the stream's end is
    /// clamped/clipped — an empty list, never an error. A range that lies entirely in the archived
    /// prefix is EMPTY (the hot slice holds no such version), never an error. The answer also reports
    /// the stream's absolute end version (<see cref="EventLogRange.End"/>).
    /// </para>
    /// </summary>
    ValueTask<EventLogRange?> ReadRangeAsync(
        Guid actorId,
        ulong fromVersion,
        ulong toVersion,
        CancellationToken ct = default
    );
}

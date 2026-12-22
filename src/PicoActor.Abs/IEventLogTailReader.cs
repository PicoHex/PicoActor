namespace PicoActor.Abs;

/// <summary>
/// The result of <see cref="IEventLogTailReader.ReadTailAsync"/>: the stream length (<paramref name="End"/>)
/// and its last events, ascending by version.
/// </summary>
/// <param name="End">The stream's event count (the version of the last event; 0 for an empty stream).</param>
/// <param name="Events">Up to <c>maxEvents</c> events, oldest first — the last ones of the stream.</param>
public sealed record EventLogTail(ulong End, IReadOnlyList<IEvent> Events);

/// <summary>
/// The result of <see cref="IEventLogTailReader.ReadRangeAsync"/>: the stream length
/// (<paramref name="End"/>) and the requested version range's events, ascending.
/// </summary>
/// <param name="End">The stream's event count (the version of the last event; 0 for an empty stream).</param>
/// <param name="Events">The events of the requested range that exist, oldest first.</param>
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
/// </summary>
public interface IEventLogTailReader
{
    /// <summary>
    /// The last <paramref name="maxEvents"/> events of the stream (oldest first) and the stream's
    /// event count, without numbering the stream from its start.
    /// <para>
    /// <paramref name="maxEvents"/> must be positive (<see cref="ArgumentOutOfRangeException"/>
    /// otherwise). A value larger than the stream answers the whole stream.
    /// </para>
    /// </summary>
    ValueTask<EventLogTail?> ReadTailAsync(
        Guid actorId,
        int maxEvents,
        CancellationToken ct = default
    );

    /// <summary>
    /// The events with version in [<paramref name="fromVersion"/>, <paramref name="toVersion"/>]
    /// (1-based, inclusive), oldest first, without numbering the stream from its start.
    /// <para>
    /// <paramref name="fromVersion"/> = 0 is invalid (<see cref="ArgumentOutOfRangeException"/>);
    /// <paramref name="toVersion"/> below <paramref name="fromVersion"/> or past the stream's end is
    /// clamped/clipped — an empty list, never an error. The answer also reports the stream's event count
    /// (<see cref="EventLogRange.End"/>).
    /// </para>
    /// </summary>
    ValueTask<EventLogRange?> ReadRangeAsync(
        Guid actorId,
        ulong fromVersion,
        ulong toVersion,
        CancellationToken ct = default
    );
}

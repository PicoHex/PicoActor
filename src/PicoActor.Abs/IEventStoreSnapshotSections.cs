namespace PicoActor.Abs;

/// <summary>
/// One SECTION of a snapshot payload the WRITER supplies: a writer-chosen <paramref name="Kind"/> label
/// and the section's bytes.
/// <para>
/// A section is not interpreted by the store — the kind is the writer's own (a schema, a field group, a
/// ledger index). What the store adds is a byte RANGE for it in the snapshot file, so a reader can fetch
/// one section (or one of its chunks) without reading the whole payload.
/// </para>
/// <para>
/// The ORDER of the sections is the payload's byte order: concatenating every section's payload in the
/// order given reproduces exactly the payload the <see cref="ActorSnapshot"/> form would have carried.
/// A reader that asks for the whole snapshot through
/// <see cref="IEventStoreSnapshot.LoadSnapshotAsync"/> therefore sees the same bytes as before.
/// </para>
/// <para>
/// A section may be supplied SEVERAL times with the same <see cref="Kind"/> (a zero-length section
/// included): those entries are the section's CHUNKS, in order, and together they are that section's
/// bytes. Splitting here is what lets a large section be read by the chunk a reader needs (the writer
/// picks the boundary, e.g. every 4k ledger records).
/// </para>
/// </summary>
/// <param name="Kind">The writer's label for this section. The store compares it, never interprets it.</param>
/// <param name="Payload">The section's bytes. Owned by the caller: copied out before the save completes.</param>
public sealed record ActorSnapshotSection(int Kind, byte[] Payload);

/// <summary>
/// A snapshot to WRITE as named sections: optional companion read/write model for
/// <see cref="IEventStoreSnapshotSections"/>.
/// <para>
/// <see cref="Version"/> has the same meaning as <see cref="ActorSnapshot.Version"/>: the number of
/// events the whole payload (all sections concatenated) covers. The payload bytes are the sections'
/// payloads in order, so a store that only knows <see cref="IEventStoreSnapshot"/> can still restore it
/// through <see cref="IEventStoreSnapshot.LoadSnapshotAsync"/>.
/// </para>
/// </summary>
/// <param name="Version">The event-count version the payload covers.</param>
/// <param name="Sections">The sections in payload byte order (repeated kinds are a section's chunks).</param>
public sealed record ActorSnapshotSections(
    ulong Version,
    IReadOnlyList<ActorSnapshotSection> Sections
);

/// <summary>
/// One DIRECTORY ENTRY of an on-disk snapshot: a section's <paramref name="Kind"/> and the byte range
/// (<paramref name="Offset"/>, <paramref name="Length"/>) inside the snapshot file that holds it.
/// <para>
/// Entries are reported in file (and therefore payload) order. Several entries with the same
/// <paramref name="Kind"/> are the CHUNKS of that section, in order — a reader asks for a chunk by its
/// index within its kind.
/// </para>
/// <para>
/// <see cref="Offset"/> is a file position, not a payload position: a reader that wants to read the
/// range itself can seek to it.
/// </para>
/// </summary>
/// <param name="Kind">The writer's section label.</param>
/// <param name="Offset">Absolute byte offset of this chunk in the snapshot file.</param>
/// <param name="Length">Byte length of this chunk.</param>
public sealed record ActorSnapshotSectionInfo(int Kind, long Offset, long Length);

/// <summary>
/// The small HEADER of an on-disk snapshot, as read by
/// <see cref="IEventStoreSnapshotSections.LoadSnapshotHeaderAsync"/>: the version and calibration a
/// rebuild uses, plus the directory of the payload's sections.
/// <para>
/// Every snapshot the store can read has a header: one written as sections reports the entries the writer
/// supplied, and a snapshot written by an OLDER store (a single payload blob with no directory) is
/// reported as one entry of <see cref="LegacySectionKind"/> spanning that payload — so a reader never
/// needs a second code path to decide whether sections exist.
/// </para>
/// <para>
/// <see cref="StreamOffset"/> and <see cref="StreamLength"/> carry the same meaning as on
/// <see cref="ActorSnapshot"/>: both are <c>0</c> when unknown (an old snapshot, or a calibration the
/// store's header could not make coherent).
/// </para>
/// </summary>
/// <param name="Version">The event-count version the payload covers.</param>
/// <param name="StreamOffset">Byte position at which the first event after <paramref name="Version"/> starts, or 0 = unknown.</param>
/// <param name="StreamLength">Stream byte length the snapshot covers, or 0 = unknown.</param>
/// <param name="Sections">The directory: one entry per section (or per chunk of a section), in payload order.</param>
public sealed record ActorSnapshotHeader(
    ulong Version,
    long StreamOffset,
    long StreamLength,
    IReadOnlyList<ActorSnapshotSectionInfo> Sections
)
{
    /// <summary>
    /// The <see cref="ActorSnapshotSectionInfo.Kind"/> an OLD single-payload snapshot is reported under:
    /// its whole payload is one section of this kind.
    /// </summary>
    public const int LegacySectionKind = 0;
}

/// <summary>
/// Optional companion contract for <see cref="IEventStoreSnapshot"/>: write a snapshot as SECTIONS and
/// read it back on demand.
/// <para>
/// Capability discovery is the same one runtime test the other capabilities use —
/// <c>store is IEventStoreSnapshotSections</c> — so a store that keeps its snapshots as one blob simply
/// does not declare it, and no caller asks a question with a configured answer.
/// </para>
/// <para>
/// <see cref="IEventStoreSnapshot"/> is NOT widened: a store that only implements it keeps working
/// unchanged, and <see cref="IEventStoreSnapshot.LoadSnapshotAsync"/> stays the whole-payload read for
/// every snapshot — an old snapshot file is still read through it, so an upgrade never has to fall back
/// to a full replay for every aggregate.
/// </para>
/// <para>
/// What a sectioned snapshot buys is a SEEK: <see cref="LoadSnapshotHeaderAsync"/> reads the header and
/// the directory (a few dozen bytes times the section count), and
/// <see cref="LoadSnapshotSectionAsync"/> / <see cref="LoadSnapshotChunkAsync"/> read only the byte
/// range of the section (or chunk) the caller asked for — never the whole payload. A snapshot written
/// as sections is ALSO a valid snapshot for <see cref="IEventStoreSnapshot.LoadSnapshotAsync"/>: the
/// store concatenates the sections in order, so the restoring path that knows nothing about sections
/// works on it byte-for-byte.
/// </para>
/// <para>
/// The read members follow the snapshot contract's answers: a missing file, an unreadable file, a bad
/// header or a directory entry that cannot be believed answer <see langword="null"/> ("no snapshot"),
/// never an exception, because the event stream is authoritative and the only other answer available is
/// a full replay. Callers validate <see cref="ActorSnapshotHeader.Version"/> against the stream before
/// using it — the store does not police a version here any more than on
/// <see cref="IEventStoreSnapshot.LoadSnapshotAsync"/>.
/// </para>
/// </summary>
public interface IEventStoreSnapshotSections : IEventStoreSnapshot
{
    /// <summary>
    /// Persist (or replace) the snapshot for <paramref name="actorId"/> as
    /// <paramref name="snapshot"/>'s sections, each of which gets its own byte range in the file so a
    /// reader can fetch it alone via <see cref="LoadSnapshotSectionAsync"/> or
    /// <see cref="LoadSnapshotChunkAsync"/>.
    /// <para>
    /// The payload is the concatenation of the sections in order — exactly the bytes an
    /// <see cref="ActorSnapshot"/> of the same version and payload would have written — so a restore
    /// through <see cref="IEventStoreSnapshot.LoadSnapshotAsync"/> keeps working byte-for-byte.
    /// </para>
    /// </summary>
    ValueTask SaveSnapshotAsync(
        Guid actorId,
        ActorSnapshotSections snapshot,
        CancellationToken ct = default
    );

    /// <summary>
    /// Read the small HEADER of the latest snapshot for <paramref name="actorId"/>: its version, its
    /// stream calibration and the directory of its sections — without reading the payload.
    /// Returns <see langword="null"/> when no snapshot exists or it cannot be read/parsed.
    /// </summary>
    ValueTask<ActorSnapshotHeader?> LoadSnapshotHeaderAsync(
        Guid actorId,
        CancellationToken ct = default
    );

    /// <summary>
    /// Read ONE section (all its chunks, concatenated in order) from the latest snapshot for
    /// <paramref name="actorId"/>, or <see langword="null"/> when no snapshot exists or it has no section
    /// of <paramref name="kind"/>.
    /// </summary>
    ValueTask<byte[]?> LoadSnapshotSectionAsync(
        Guid actorId,
        int kind,
        CancellationToken ct = default
    );

    /// <summary>
    /// Read ONE CHUNK of a section: the <paramref name="chunkIndex"/>-th directory entry with
    /// <paramref name="kind"/> (0-based, in file order). Returns <see langword="null"/> when no snapshot
    /// exists or that kind has no such chunk.
    /// </summary>
    ValueTask<byte[]?> LoadSnapshotChunkAsync(
        Guid actorId,
        int kind,
        int chunkIndex,
        CancellationToken ct = default
    );
}

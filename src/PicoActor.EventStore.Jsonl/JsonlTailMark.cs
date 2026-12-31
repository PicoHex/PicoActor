namespace PicoActor.EventStore.Jsonl;

/// <summary>
/// The stream TAIL MARK: the small sidecar record the append path leaves behind so a reader can learn a
/// stream's event count without counting its lines from the start.
/// <para>
/// <code>
///   0   magic            4   "PAMK"
///   4   u64 version           the event count at the moment the mark was written
///   12  u64 length            the stream file's byte length at that moment
///   20  u64 witness           CoveredPrefixWitness(stream, length) — 64 head + 4096 tail bytes FNV-1a
/// </code>
/// </para>
/// <para>
/// It is an ACCELERATOR and never truth: the stream is. A mark is BELIEVED only when it can be verified
/// against the stream — the recorded length is a line boundary inside the file and the prefix before it
/// still hashes to the recorded witness (the same two checks the snapshot calibration passes) — and a
/// refused mark costs a byte scan, never a wrong count. It is rewritten every
/// <see cref="MarkStride"/> events (and on the first append a store instance performs), so between the
/// mark and the end of the file there are at most a stride's worth of lines to count.
/// </para>
/// </summary>
internal static class JsonlTailMark
{
    /// <summary>How many events a mark covers before the append path refreshes it.</summary>
    internal const int MarkStride = 128;

    /// <summary>Bytes of the mark record: 4 magic + 8 version + 8 length + 8 witness.</summary>
    internal const int MarkBytes = 28;

    private static ReadOnlySpan<byte> Magic => "PAMK"u8;

    /// <summary>One verified-or-not tail mark record, as read from its file.</summary>
    internal readonly record struct Mark(ulong Version, long Length, ulong Witness);

    /// <summary>
    /// Write the mark for (<paramref name="version"/>, <paramref name="length"/>) with the prefix
    /// <paramref name="witness"/>. A SMALL overwrite, not a temp-and-rename: a torn mark fails its magic
    /// or length check on read and is simply not believed, which is the same answer as no mark at all.
    /// </summary>
    internal static void Write(string path, ulong version, long length, ulong witness)
    {
        var bytes = new byte[MarkBytes];
        Magic.CopyTo(bytes);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(4, 8), version);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(12, 8), (ulong)length);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(20, 8), witness);

        var directory = Path.GetDirectoryName(path);
        if (!string.IsNullOrEmpty(directory))
            Directory.CreateDirectory(directory);

        using var stream = new FileStream(
            path,
            FileMode.Create,
            FileAccess.Write,
            FileShare.Read,
            64,
            FileOptions.WriteThrough
        );
        stream.Write(bytes);
    }

    /// <summary>
    /// Read a mark file. False (no mark / unreadable / malformed) — never an exception.
    /// The caller still has to VERIFY it against the stream: a mark that is legible is not yet believed.
    /// </summary>
    internal static bool TryRead(string path, out Mark mark)
    {
        mark = default;

        try
        {
            if (!File.Exists(path))
                return false;

            var bytes = File.ReadAllBytes(path);
            if (bytes.Length != MarkBytes || !bytes.AsSpan(0, 4).SequenceEqual(Magic))
                return false;

            var version = BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(4, 8));
            var length = (long)BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(12, 8));
            var witness = BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(20, 8));

            if (version == 0 || length < 0 || witness == 0)
                return false;

            mark = new Mark(version, length, witness);
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }
}

/// <summary>
/// Walking a JSONL stream BACKWARDS by line, so a tail read costs the lines AFTER the answer rather
/// than the bytes before it. The line rule is <see cref="JsonlLines"/>'s, unchanged: a line ends at
/// <c>\n</c>, a blank line (space/tab/CR only) is not an event, and the bytes after the last newline are
/// the torn tail a crash leaves — never an event.
/// </summary>
internal static class JsonlReverseScan
{
    private const int BlockBytes = 64 * 1024;

    /// <summary>
    /// The byte offset at which ABSOLUTE version <paramref name="first"/> starts, given the stream's
    /// absolute end version <paramref name="end"/>, walking the file's END backwards. Counts only
    /// complete, non-blank lines inside the hot slice — a line starting before <paramref name="floor"/>
    /// (the PASTREAM header's length, 0 when there is no header) is never counted. Returns
    /// <paramref name="floor"/> when the hot slice holds fewer events than asked (the caller's own count
    /// guards that).
    /// </summary>
    internal static long FindVersionStart(
        FileStream stream,
        long fileLength,
        ulong end,
        ulong first,
        long floor = 0
    )
    {
        if (fileLength <= floor || end < first)
            return floor;

        var need = (long)(end - first) + 1;
        var buffer = ArrayPool<byte>.Shared.Rent(BlockBytes);

        try
        {
            long windowStart = fileLength;
            long windowEnd = fileLength;

            // The largest index < before holding '\n', or -1 when there is none.
            long LastNewlineBefore(long before)
            {
                var pos = before;
                while (pos > 0)
                {
                    if (pos <= windowStart)
                    {
                        windowEnd = pos;
                        windowStart = Math.Max(0, pos - BlockBytes);
                        var loaded = (int)(windowEnd - windowStart);
                        stream.Position = windowStart;
                        stream.ReadExactly(buffer, 0, loaded);
                    }

                    var from = Math.Min(pos, windowEnd) - 1;
                    for (var i = from; i >= windowStart; i--)
                    {
                        if (buffer[(int)(i - windowStart)] == JsonlLines.NewLine)
                            return i;
                    }

                    pos = windowStart;
                }

                return -1;
            }

            // The bytes after the last newline are the torn tail: not an event, not counted.
            var lastNewline = LastNewlineBefore(fileLength);
            if (lastNewline < floor)
                return floor;

            var lineEnd = lastNewline + 1; // exclusive end of the last COMPLETE line
            var counted = 0L;

            while (true)
            {
                // The line's terminator sits at lineEnd - 1; its predecessor's is the newline before it.
                var prev = LastNewlineBefore(lineEnd - 1);
                var lineStart = prev + 1;
                var contentEnd = lineEnd - 1; // excludes the terminator

                // A line that starts before the floor IS the header (or lies before the slice): the
                // hot slice holds fewer events than asked, and the answer is the slice's first byte.
                if (lineStart < floor)
                    return floor;

                if (!IsBlank(stream, lineStart, contentEnd))
                {
                    counted++;
                    if (counted == need)
                        return lineStart;
                }

                if (lineStart <= floor)
                    return floor; // fewer events than asked: the hot slice starts here anyway

                lineEnd = prev + 1; // the previous line ends just after its own newline
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static bool IsBlank(FileStream stream, long start, long end)
    {
        if (end <= start)
            return true;

        var length = (int)Math.Min(4096, end - start);
        var buffer = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            var pos = start;
            while (pos < end)
            {
                var take = (int)Math.Min(length, end - pos);
                stream.Position = pos;
                stream.ReadExactly(buffer, 0, take);
                for (var i = 0; i < take; i++)
                {
                    if (!JsonlLines.IsBlankByte(buffer[i]))
                        return false;
                }

                pos += take;
            }

            return true;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}

namespace PicoActor.EventStore.Jsonl;

/// <summary>
/// The immutable archived segment of one cut. It covers the half-open version range
/// (<see cref="FromVersion"/>, <see cref="ToVersion"/>] and holds exactly
/// <c>ToVersion - FromVersion</c> events — RAW event-line bytes copied out of the old hot stream, never
/// re-encoded.
/// <para>
/// Format:
/// <code>
/// #!PASEG/1 actorId=&lt;guid D&gt; ordinal=&lt;n&gt; from=&lt;u64&gt; to=&lt;u64&gt; count=&lt;u64&gt;\n
/// &lt;original hot-stream event line bytes, versions from+1..to, blank lines included&gt;
/// </code>
/// </para>
/// </summary>
internal readonly record struct SegmentHeader(
    Guid ActorId,
    int Ordinal,
    ulong FromVersion,
    ulong ToVersion
)
{
    internal ulong Count => ToVersion - FromVersion;
}

internal static class JsonlSegmentFile
{
    internal const string MagicText = "#!PASEG/1";

    internal static ReadOnlySpan<byte> Magic => "#!PASEG/1"u8;

    private const int MaxHeaderBytes = 1024;

    internal static byte[] EncodeHeader(SegmentHeader header)
    {
        if (header.Ordinal <= 0)
            throw new ArgumentOutOfRangeException(nameof(header), "ordinal must be positive");
        if (header.ToVersion <= header.FromVersion)
            throw new ArgumentOutOfRangeException(
                nameof(header),
                "a segment must cover at least one version"
            );

        var line =
            $"{MagicText} actorId={header.ActorId:D} ordinal={header.Ordinal.ToString(CultureInfo.InvariantCulture)} "
            + $"from={header.FromVersion.ToString(CultureInfo.InvariantCulture)} "
            + $"to={header.ToVersion.ToString(CultureInfo.InvariantCulture)} "
            + $"count={header.Count.ToString(CultureInfo.InvariantCulture)}\n";
        return Encoding.UTF8.GetBytes(line);
    }

    /// <summary>
    /// Read and validate the segment header from the start of <paramref name="stream"/>, leaving the
    /// stream at the first body byte. A malformed header raises <see cref="InvalidOperationException"/>:
    /// the manifest listed this file, so a header that contradicts the format is an error to
    /// reconcile, never something to read past.
    /// </summary>
    internal static SegmentHeader ReadHeader(Stream stream, string path)
    {
        ArgumentNullException.ThrowIfNull(stream);

        stream.Position = 0;
        var bytes = new List<byte>(96);
        while (true)
        {
            var next = stream.ReadByte();
            if (next < 0)
                throw new InvalidOperationException(
                    $"Segment file '{path}' has no terminated header line."
                );
            bytes.Add((byte)next);
            if (next == JsonlLines.NewLine)
                break;
            if (bytes.Count > MaxHeaderBytes)
                throw new InvalidOperationException(
                    $"Segment file '{path}' has a header line longer than {MaxHeaderBytes} bytes."
                );
        }

        var line = Encoding.UTF8.GetString(CollectionsMarshal.AsSpan(bytes))[..^1];
        if (!line.StartsWith(MagicText + " ", StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"Segment file '{path}' does not start with '{MagicText} ...': '{line}'."
            );

        Guid actorId = default;
        var ordinal = 0;
        ulong fromVersion = 0;
        ulong toVersion = 0;
        ulong count = 0;
        var seen = 0;

        foreach (var token in line[(MagicText.Length + 1)..].Split(' '))
        {
            var equals = token.IndexOf('=');
            if (equals <= 0)
                throw new InvalidOperationException(
                    $"Segment file '{path}' has a malformed header token '{token}'."
                );

            var key = token[..equals];
            var value = token[(equals + 1)..];
            switch (key)
            {
                case "actorId":
                    if (
                        !Guid.TryParseExact(value, "D", out actorId)
                        || !string.Equals(
                            actorId.ToString("D"),
                            value,
                            StringComparison.OrdinalIgnoreCase
                        )
                    )
                        throw new InvalidOperationException(
                            $"Segment file '{path}' has an invalid actorId '{value}'."
                        );
                    seen |= 1;
                    break;
                case "ordinal":
                    if (
                        !int.TryParse(
                            value,
                            NumberStyles.None,
                            CultureInfo.InvariantCulture,
                            out ordinal
                        )
                        || ordinal <= 0
                    )
                        throw new InvalidOperationException(
                            $"Segment file '{path}' has an invalid ordinal '{value}'."
                        );
                    seen |= 2;
                    break;
                case "from":
                    if (!TryParseUInt64(value, out fromVersion))
                        throw new InvalidOperationException(
                            $"Segment file '{path}' has an invalid from '{value}'."
                        );
                    seen |= 4;
                    break;
                case "to":
                    if (!TryParseUInt64(value, out toVersion))
                        throw new InvalidOperationException(
                            $"Segment file '{path}' has an invalid to '{value}'."
                        );
                    seen |= 8;
                    break;
                case "count":
                    if (!TryParseUInt64(value, out count))
                        throw new InvalidOperationException(
                            $"Segment file '{path}' has an invalid count '{value}'."
                        );
                    seen |= 16;
                    break;
                default:
                    throw new InvalidOperationException(
                        $"Segment file '{path}' has an unknown header field '{key}'."
                    );
            }
        }

        if (seen != 31)
            throw new InvalidOperationException(
                $"Segment file '{path}' is missing one of actorId/ordinal/from/to/count."
            );
        if (toVersion <= fromVersion)
            throw new InvalidOperationException(
                $"Segment file '{path}' covers an empty or inverted range ({fromVersion}, {toVersion}]."
            );
        if (count != toVersion - fromVersion)
            throw new InvalidOperationException(
                $"Segment file '{path}' records count={count} but its range ({fromVersion}, {toVersion}] holds {toVersion - fromVersion} versions."
            );

        return new SegmentHeader(actorId, ordinal, fromVersion, toVersion);
    }

    private static bool TryParseUInt64(string value, out ulong result) =>
        ulong.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out result);

    /// <summary>
    /// Write an immutable segment file atomically: a same-directory temp, header + raw body bytes
    /// copied out of <paramref name="source"/> over [<paramref name="fromOffset"/>,
    /// <paramref name="toOffset"/>), flush to disk, then a NON-overwriting rename. An existing final
    /// name is never replaced — adoption of a matching orphan is the caller's decision, before calling
    /// this method.
    /// </summary>
    internal static void WriteImmutable(
        string path,
        SegmentHeader header,
        Stream source,
        long fromOffset,
        long toOffset
    )
    {
        var directory = Path.GetDirectoryName(path);
        if (!string.IsNullOrEmpty(directory))
            Directory.CreateDirectory(directory);

        var temp = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            using (
                var stream = new FileStream(
                    temp,
                    FileMode.CreateNew,
                    FileAccess.Write,
                    FileShare.None,
                    bufferSize: 64 * 1024,
                    FileOptions.WriteThrough
                )
            )
            {
                stream.Write(EncodeHeader(header));
                CopyRange(source, fromOffset, toOffset, stream);
                stream.Flush(flushToDisk: true);
            }

            File.Move(temp, path, overwrite: false);
        }
        catch
        {
            TryDelete(temp);
            throw;
        }
    }

    private static void CopyRange(Stream source, long fromOffset, long toOffset, FileStream dest)
    {
        if (toOffset < fromOffset)
            throw new ArgumentOutOfRangeException(
                nameof(toOffset),
                "the raw slice end precedes its start"
            );

        var remaining = toOffset - fromOffset;
        if (remaining == 0)
            return;

        source.Position = fromOffset;
        var buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);
        try
        {
            while (remaining > 0)
            {
                var want = (int)Math.Min(buffer.Length, remaining);
                var read = source.Read(buffer, 0, want);
                if (read <= 0)
                    throw new IOException(
                        "The hot stream ended before the segment's raw slice did."
                    );
                dest.Write(buffer, 0, read);
                remaining -= read;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static void TryDelete(string path)
    {
        try
        {
            if (File.Exists(path))
                File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // The original failure is the one to report.
        }
    }
}

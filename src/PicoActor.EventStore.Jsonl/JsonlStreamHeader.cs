namespace PicoActor.EventStore.Jsonl;

/// <summary>
/// The persisted BASE VERSION of a compacted hot stream, read off its first line. An uncompacted
/// stream has no header at all (<see cref="None"/> — base 0, length 0), so the legacy bytes stay
/// byte-for-byte unchanged; a stream that was cut once carries the header forever and its base
/// advances by rewriting the line together with the truncated tail in ONE atomic rename.
/// <para>
/// The format is fixed:
/// <code>
/// #!PASTREAM/1 base=&lt;decimal ulong&gt; kind=&lt;url-escaped stream kind&gt;\n
/// </code>
/// The stream kind (the first event's concrete type name at the first cut) is persisted here so
/// enumeration never has to parse an event line to know it, and so an archived compacted stream still
/// reports its logical kind.
/// </para>
/// <para>
/// A malformed header line (missing magic, missing/invalid base or kind, missing newline, over-long)
/// raises <see cref="InvalidDataException"/>: the file IS a compacted stream whose base cannot be
/// trusted, and guessing base 0 would silently misnumber every event. A stream that does not start with
/// <c>#</c> has no header — a JSON event line starts with <c>{</c>, and a blank/empty file has no
/// header either.
/// </para>
/// </summary>
internal readonly record struct StreamHeader(ulong BaseVersion, string? Kind, long Length)
{
    internal static readonly StreamHeader None = new(0, null, 0);

    internal bool Present => Length > 0;

    /// <summary>The absolute end version of a hot slice with <paramref name="hotCount"/> events.</summary>
    internal ulong EndOf(ulong hotCount) => BaseVersion + hotCount;
}

internal static class JsonlStreamHeader
{
    internal const string MagicText = "#!PASTREAM/1";

    internal static ReadOnlySpan<byte> Magic => "#!PASTREAM/1"u8;

    private const int MaxHeaderBytes = 4096;

    /// <summary>Encode the header line (terminator included).</summary>
    internal static byte[] Encode(ulong baseVersion, string kind)
    {
        ArgumentNullException.ThrowIfNull(kind);
        var line =
            $"{MagicText} base={baseVersion.ToString(CultureInfo.InvariantCulture)} kind={Uri.EscapeDataString(kind)}\n";
        return Encoding.UTF8.GetBytes(line);
    }

    /// <summary>
    /// Read the header at the START of <paramref name="stream"/> (seekable): returns
    /// <see cref="StreamHeader.None"/> and leaves the stream at position 0 when the first byte is not
    /// <c>#</c>; otherwise leaves the stream just past the header line. A malformed header throws
    /// <see cref="InvalidDataException"/>.
    /// </summary>
    internal static StreamHeader ReadAtStart(Stream stream)
    {
        ArgumentNullException.ThrowIfNull(stream);

        stream.Position = 0;
        var first = stream.ReadByte();
        if (first < 0)
            return StreamHeader.None;

        if (first != (byte)'#')
        {
            stream.Position = 0;
            return StreamHeader.None;
        }

        var bytes = new List<byte>(128) { (byte)first };
        var foundNewline = first == JsonlLines.NewLine;
        while (!foundNewline)
        {
            var next = stream.ReadByte();
            if (next < 0)
                throw new InvalidDataException(
                    "The stream starts with '#' but its stream header line is not newline-terminated."
                );
            bytes.Add((byte)next);
            if (bytes.Count > MaxHeaderBytes)
                throw new InvalidDataException(
                    $"The stream header line is longer than {MaxHeaderBytes} bytes."
                );
            if (next == JsonlLines.NewLine)
                foundNewline = true;
        }

        var length = bytes.Count;
        var line = Encoding.UTF8.GetString(CollectionsMarshal.AsSpan(bytes));
        // Strip the '\n' terminator (the encoder writes LF only; a CR is not part of the rule).
        var text = line[..^1];
        if (!text.StartsWith(MagicText + " ", StringComparison.Ordinal))
            throw new InvalidDataException(
                $"The stream header does not start with '{MagicText} base=... kind=...': '{text}'."
            );

        var rest = text[(MagicText.Length + 1)..];
        var separator = rest.IndexOf(' ');
        if (separator <= 0 || separator == rest.Length - 1)
            throw new InvalidDataException(
                $"The stream header must carry exactly 'base=<n> kind=<kind>': '{text}'."
            );

        var baseToken = rest[..separator];
        var kindToken = rest[(separator + 1)..];
        if (!baseToken.StartsWith("base=", StringComparison.Ordinal))
            throw new InvalidDataException($"The stream header has no base token: '{text}'.");
        if (!kindToken.StartsWith("kind=", StringComparison.Ordinal))
            throw new InvalidDataException($"The stream header has no kind token: '{text}'.");

        if (
            !ulong.TryParse(
                baseToken.AsSpan(5),
                NumberStyles.None,
                CultureInfo.InvariantCulture,
                out var baseVersion
            )
        )
            throw new InvalidDataException(
                $"The stream header base is not an unsigned decimal integer: '{text}'."
            );

        var kindText = kindToken[5..];
        if (kindText.Length == 0)
            throw new InvalidDataException($"The stream header kind is empty: '{text}'.");

        string kind;
        try
        {
            kind = Uri.UnescapeDataString(kindText);
        }
        catch (Exception ex) when (ex is UriFormatException or ArgumentException)
        {
            throw new InvalidDataException(
                $"The stream header kind '{kindText}' is not a valid url-escaped value.",
                ex
            );
        }

        if (kind.Length == 0 || kind.AsSpan().IndexOfAny('\n', '\r', ' ') >= 0)
            throw new InvalidDataException(
                $"The stream header kind '{kind}' is empty or carries a separator."
            );

        return new StreamHeader(baseVersion, kind, length);
    }
}

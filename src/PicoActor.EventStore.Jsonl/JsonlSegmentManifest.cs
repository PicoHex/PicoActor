namespace PicoActor.EventStore.Jsonl;

/// <summary>One entry of the per-actor segment manifest: the immutable segment's range and ordinal.</summary>
internal sealed record SegmentManifestEntry(int Ordinal, ulong FromVersion, ulong ToVersion);

/// <summary>
/// The per-actor segment manifest: the single trusted list of retained segments plus the persisted
/// base version and stream kind. Written ATOMICALLY (temp + flush-to-disk + rename over), never
/// appended, and parsed strictly — a manifest that is truncated, malformed, non-contiguous or
/// contradicts its own base version raises <see cref="InvalidOperationException"/>; it is never
/// silently treated as empty and never auto-repaired.
/// <para>
/// Wire format (fixed fields, hand-written JSON — no reflection serializer):
/// <code>
/// {"format":1,"actorId":"&lt;guid D&gt;","baseVersion":&lt;u64&gt;,"streamKind":"&lt;escaped&gt;","segments":[{"ordinal":&lt;n&gt;,"fromVersion":&lt;u64&gt;,"toVersion":&lt;u64&gt;},...]}
/// </code>
/// </para>
/// </summary>
internal sealed record JsonlSegmentManifest(
    Guid ActorId,
    ulong BaseVersion,
    string StreamKind,
    IReadOnlyList<SegmentManifestEntry> Segments
)
{
    /// <summary>Encode the manifest as compact UTF-8 JSON.</summary>
    internal static byte[] Encode(JsonlSegmentManifest manifest)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(manifest.StreamKind);
        ArgumentNullException.ThrowIfNull(manifest.Segments);

        var text = new StringBuilder(160);
        text.Append("{\"format\":1,\"actorId\":\"")
            .Append(manifest.ActorId.ToString("D"))
            .Append("\",\"baseVersion\":")
            .Append(manifest.BaseVersion.ToString(CultureInfo.InvariantCulture))
            .Append(",\"streamKind\":\"");
        AppendJsonString(text, manifest.StreamKind);
        text.Append("\",\"segments\":[");
        for (var i = 0; i < manifest.Segments.Count; i++)
        {
            var entry = manifest.Segments[i];
            if (i > 0)
                text.Append(',');
            text.Append("{\"ordinal\":")
                .Append(entry.Ordinal.ToString(CultureInfo.InvariantCulture))
                .Append(",\"fromVersion\":")
                .Append(entry.FromVersion.ToString(CultureInfo.InvariantCulture))
                .Append(",\"toVersion\":")
                .Append(entry.ToVersion.ToString(CultureInfo.InvariantCulture))
                .Append('}');
        }

        text.Append("]}");
        return Encoding.UTF8.GetBytes(text.ToString());
    }

    /// <summary>
    /// Decode and validate one manifest, expecting <paramref name="expectedActorId"/>. Every failure
    /// (malformed JSON, missing or extra field, wrong format, actor mismatch, broken continuity,
    /// segment list contradicting the base version) throws <see cref="InvalidOperationException"/>.
    /// </summary>
    internal static JsonlSegmentManifest Decode(ReadOnlySpan<byte> bytes, Guid expectedActorId)
    {
        int format;
        string actorText;
        ulong baseVersion;
        string streamKind;
        List<SegmentManifestEntry> segments;

        try
        {
            var reader = new ManifestReader(bytes);
            reader.SkipWhitespace();
            reader.Expect('{');

            int? seenFormat = null;
            string? seenActor = null;
            ulong? seenBase = null;
            string? seenKind = null;
            List<SegmentManifestEntry>? seenSegments = null;
            var first = true;

            while (true)
            {
                reader.SkipWhitespace();
                if (reader.TryConsume('}'))
                    break;

                if (!first)
                    reader.Expect(',');
                first = false;
                reader.SkipWhitespace();

                var name = reader.ReadString();
                reader.SkipWhitespace();
                reader.Expect(':');
                reader.SkipWhitespace();

                switch (name)
                {
                    case "format":
                        if (seenFormat is not null)
                            reader.Fail("duplicate field 'format'");
                        seenFormat = reader.ReadInt32();
                        break;
                    case "actorId":
                        if (seenActor is not null)
                            reader.Fail("duplicate field 'actorId'");
                        seenActor = reader.ReadString();
                        break;
                    case "baseVersion":
                        if (seenBase is not null)
                            reader.Fail("duplicate field 'baseVersion'");
                        seenBase = reader.ReadUInt64();
                        break;
                    case "streamKind":
                        if (seenKind is not null)
                            reader.Fail("duplicate field 'streamKind'");
                        seenKind = reader.ReadString();
                        break;
                    case "segments":
                        if (seenSegments is not null)
                            reader.Fail("duplicate field 'segments'");
                        seenSegments = ReadSegments(ref reader);
                        break;
                    default:
                        reader.Fail($"unknown field '{name}'");
                        break;
                }
            }

            reader.SkipWhitespace();
            if (!reader.AtEnd)
                reader.Fail("trailing bytes after the manifest object");

            if (seenFormat is null)
                reader.Fail("missing field 'format'");
            if (seenActor is null)
                reader.Fail("missing field 'actorId'");
            if (seenBase is null)
                reader.Fail("missing field 'baseVersion'");
            if (seenKind is null)
                reader.Fail("missing field 'streamKind'");
            if (seenSegments is null)
                reader.Fail("missing field 'segments'");

            format = seenFormat!.Value;
            actorText = seenActor!;
            baseVersion = seenBase!.Value;
            streamKind = seenKind!;
            segments = seenSegments!;
        }
        catch (Exception ex) when (ex is FormatException or OverflowException or ArgumentException)
        {
            throw new InvalidOperationException(
                $"The segment manifest is malformed: {ex.Message}",
                ex
            );
        }

        if (format != 1)
            throw new InvalidOperationException(
                $"The segment manifest has unsupported format {format} (this store reads format 1)."
            );

        if (!Guid.TryParseExact(actorText, "D", out var actorId))
            throw new InvalidOperationException(
                $"The segment manifest has an invalid actorId '{actorText}'."
            );

        if (actorId != expectedActorId)
            throw new InvalidOperationException(
                $"The segment manifest belongs to aggregate '{actorId:D}', not '{expectedActorId:D}'."
            );

        var manifest = new JsonlSegmentManifest(actorId, baseVersion, streamKind, segments);
        manifest.Validate();
        return manifest;
    }

    /// <summary>
    /// The continuity contract: ordinals 1,2,3… (retention may delete a PREFIX, so the first retained
    /// ordinal need not be 1 but the remaining ones are consecutive), every segment covers at least one
    /// version, adjacent segments satisfy <c>S[n].ToVersion == S[n+1].FromVersion</c>, and the last
    /// retained segment ends at the persisted base version.
    /// </summary>
    internal void Validate()
    {
        if (string.IsNullOrEmpty(StreamKind))
            throw new InvalidOperationException(
                "The segment manifest carries an empty stream kind."
            );

        if (Segments is null)
            throw new InvalidOperationException("The segment manifest has no segment list.");

        for (var i = 0; i < Segments.Count; i++)
        {
            var entry = Segments[i];
            if (entry is null)
                throw new InvalidOperationException(
                    $"The segment manifest segment at index {i} is null."
                );
            if (entry.Ordinal <= 0)
                throw new InvalidOperationException(
                    $"The segment manifest has a non-positive ordinal {entry.Ordinal}."
                );
            if (entry.ToVersion <= entry.FromVersion)
                throw new InvalidOperationException(
                    $"The segment manifest segment {entry.Ordinal} covers an empty or inverted range "
                        + $"({entry.FromVersion}, {entry.ToVersion}]."
                );

            if (i == 0)
                continue;

            var previous = Segments[i - 1];
            if (entry.Ordinal != previous.Ordinal + 1)
                throw new InvalidOperationException(
                    $"The segment manifest ordinals are not consecutive: {previous.Ordinal} then "
                        + $"{entry.Ordinal}."
                );
            if (entry.FromVersion != previous.ToVersion)
                throw new InvalidOperationException(
                    $"The segment manifest is not contiguous at ordinal {entry.Ordinal}: the previous "
                        + $"segment ends at {previous.ToVersion} while this one starts at "
                        + $"{entry.FromVersion}."
                );
        }

        if (Segments.Count > 0 && Segments[^1].ToVersion != BaseVersion)
            throw new InvalidOperationException(
                $"The segment manifest baseVersion {BaseVersion} disagrees with its last segment "
                    + $"(toVersion {Segments[^1].ToVersion})."
            );
    }

    private static List<SegmentManifestEntry> ReadSegments(ref ManifestReader reader)
    {
        reader.Expect('[');
        var entries = new List<SegmentManifestEntry>();
        var first = true;
        while (true)
        {
            reader.SkipWhitespace();
            if (reader.TryConsume(']'))
                break;

            if (!first)
                reader.Expect(',');
            first = false;
            reader.SkipWhitespace();
            reader.Expect('{');

            int? ordinal = null;
            ulong? from = null;
            ulong? to = null;
            var firstField = true;
            while (true)
            {
                reader.SkipWhitespace();
                if (reader.TryConsume('}'))
                    break;

                if (!firstField)
                    reader.Expect(',');
                firstField = false;
                reader.SkipWhitespace();

                var name = reader.ReadString();
                reader.SkipWhitespace();
                reader.Expect(':');
                reader.SkipWhitespace();

                switch (name)
                {
                    case "ordinal":
                        if (ordinal is not null)
                            reader.Fail("duplicate segment field 'ordinal'");
                        ordinal = reader.ReadInt32();
                        break;
                    case "fromVersion":
                        if (from is not null)
                            reader.Fail("duplicate segment field 'fromVersion'");
                        from = reader.ReadUInt64();
                        break;
                    case "toVersion":
                        if (to is not null)
                            reader.Fail("duplicate segment field 'toVersion'");
                        to = reader.ReadUInt64();
                        break;
                    default:
                        reader.Fail($"unknown segment field '{name}'");
                        break;
                }
            }

            if (ordinal is null)
                reader.Fail("missing segment field 'ordinal'");
            if (from is null)
                reader.Fail("missing segment field 'fromVersion'");
            if (to is null)
                reader.Fail("missing segment field 'toVersion'");
            entries.Add(new SegmentManifestEntry(ordinal!.Value, from!.Value, to!.Value));
        }

        reader.SkipWhitespace();
        return entries;
    }

    private static void AppendJsonString(StringBuilder text, string value)
    {
        foreach (var c in value)
        {
            switch (c)
            {
                case '"':
                    text.Append("\\\"");
                    break;
                case '\\':
                    text.Append("\\\\");
                    break;
                case '\b':
                    text.Append("\\b");
                    break;
                case '\f':
                    text.Append("\\f");
                    break;
                case '\n':
                    text.Append("\\n");
                    break;
                case '\r':
                    text.Append("\\r");
                    break;
                case '\t':
                    text.Append("\\t");
                    break;
                default:
                    if (c < 0x20)
                        text.Append("\\u")
                            .Append(((int)c).ToString("x4", CultureInfo.InvariantCulture));
                    else
                        text.Append(c);
                    break;
            }
        }
    }

    /// <summary>
    /// A strict minimal JSON reader for the manifest's fixed shape. Everything that is not this
    /// grammar is a <see cref="FormatException"/> the caller wraps in
    /// <see cref="InvalidOperationException"/>.
    /// </summary>
    private ref struct ManifestReader(ReadOnlySpan<byte> bytes)
    {
        private readonly ReadOnlySpan<byte> _bytes = bytes;
        private int _position;

        internal readonly bool AtEnd => _position >= _bytes.Length;

        internal void Fail(string message) => throw new FormatException(message);

        internal void SkipWhitespace()
        {
            while (
                _position < _bytes.Length
                && _bytes[_position] is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n'
            )
                _position++;
        }

        internal bool TryConsume(char expected)
        {
            if (_position < _bytes.Length && _bytes[_position] == (byte)expected)
            {
                _position++;
                return true;
            }

            return false;
        }

        internal void Expect(char expected)
        {
            if (!TryConsume(expected))
                Fail($"expected '{expected}' at byte {_position}");
        }

        internal string ReadString()
        {
            Expect('"');
            using var buffer = new MemoryStream();
            while (true)
            {
                if (_position >= _bytes.Length)
                    Fail("unterminated string");

                var value = _bytes[_position++];
                if (value == (byte)'"')
                    break;
                if (value != (byte)'\\')
                {
                    buffer.WriteByte(value);
                    continue;
                }

                if (_position >= _bytes.Length)
                    Fail("unterminated escape");
                var escape = (char)_bytes[_position++];
                switch (escape)
                {
                    case '"':
                        buffer.WriteByte((byte)'"');
                        break;
                    case '\\':
                        buffer.WriteByte((byte)'\\');
                        break;
                    case '/':
                        buffer.WriteByte((byte)'/');
                        break;
                    case 'b':
                        buffer.WriteByte((byte)'\b');
                        break;
                    case 'f':
                        buffer.WriteByte((byte)'\f');
                        break;
                    case 'n':
                        buffer.WriteByte((byte)'\n');
                        break;
                    case 'r':
                        buffer.WriteByte((byte)'\r');
                        break;
                    case 't':
                        buffer.WriteByte((byte)'\t');
                        break;
                    case 'u':
                        AppendUnicodeEscape(buffer);
                        break;
                    default:
                        Fail($"invalid string escape '\\{escape}'");
                        break;
                }
            }

            return Encoding.UTF8.GetString(buffer.GetBuffer(), 0, (int)buffer.Length);
        }

        private void AppendUnicodeEscape(MemoryStream buffer)
        {
            var first = ReadHex4();
            string decoded;
            if (first is >= 0xD800 and <= 0xDBFF)
            {
                if (
                    _position + 1 >= _bytes.Length
                    || _bytes[_position] != (byte)'\\'
                    || _bytes[_position + 1] != (byte)'u'
                )
                    Fail("high surrogate without a low surrogate");
                _position += 2;
                var second = ReadHex4();
                if (second is < 0xDC00 or > 0xDFFF)
                    Fail("invalid low surrogate");
                decoded = char.ConvertFromUtf32(char.ConvertToUtf32((char)first, (char)second));
            }
            else
            {
                if (first is >= 0xDC00 and <= 0xDFFF)
                    Fail("low surrogate without a high surrogate");
                decoded = char.ConvertFromUtf32(first);
            }

            var encoded = Encoding.UTF8.GetBytes(decoded);
            buffer.Write(encoded, 0, encoded.Length);
        }

        private int ReadHex4()
        {
            if (_position + 4 > _bytes.Length)
                Fail("truncated unicode escape");
            var value = 0;
            for (var i = 0; i < 4; i++)
            {
                var c = (char)_bytes[_position++];
                var digit =
                    c is >= '0' and <= '9' ? c - '0'
                    : c is >= 'a' and <= 'f' ? c - 'a' + 10
                    : c is >= 'A' and <= 'F' ? c - 'A' + 10
                    : -1;
                if (digit < 0)
                    Fail($"invalid hex digit '{c}'");
                value = (value << 4) | digit;
            }

            return value;
        }

        internal ulong ReadUInt64()
        {
            if (_position >= _bytes.Length || _bytes[_position] is < (byte)'0' or > (byte)'9')
                Fail($"expected an unsigned integer at byte {_position}");

            ulong value = 0;
            while (_position < _bytes.Length && _bytes[_position] is >= (byte)'0' and <= (byte)'9')
            {
                var digit = (ulong)(_bytes[_position] - (byte)'0');
                if (value > (ulong.MaxValue - digit) / 10)
                    Fail("unsigned integer overflows");
                value = value * 10 + digit;
                _position++;
            }

            return value;
        }

        internal int ReadInt32()
        {
            var value = ReadUInt64();
            if (value > int.MaxValue)
                Fail("integer overflows Int32");
            return (int)value;
        }
    }
}

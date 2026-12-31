namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// The JSONL store (default IdOnly layout) satisfies the compaction conformance contract over a temp
/// directory. The fixture hooks arrange the crash windows and snapshot deletion by editing the durable
/// files directly — the store under test never gets a shortcut that production would not have.
/// </summary>
[InheritsTests]
public sealed class JsonlCompactionConformanceTests : CompactedStreamStoreConformanceBase
{
    private JsonlEventStore<ConformanceEvent> _store = null!;
    private string _root = string.Empty;

    protected override (
        IEventStore Store,
        ICompactedEventStore Compacted,
        IEventLogReader Reader,
        IEventLogTailReader Tail,
        IEventStoreSnapshot Snapshots
    ) Create()
    {
        _root = TestRoots.Create();
        _store = new JsonlEventStore<ConformanceEvent>(_root);
        return (_store, _store, _store, _store, _store);
    }

    protected override Task RemoveSnapshotAsync(Guid actorId)
    {
        var path = Path.Combine(_root + "-snapshots", actorId.ToString("D") + ".snap");
        if (File.Exists(path))
            File.Delete(path);
        return Task.CompletedTask;
    }

    protected override async Task ArrangeSegmentOrphanAsync(Guid actorId, ulong atVersion)
    {
        var hotPath = CompactionFixtures.FindHotPath(_root, actorId);
        var bytes = await File.ReadAllBytesAsync(hotPath);
        var headerLength = CompactionFixtures.HeaderLength(bytes);
        var baseVersion = CompactionFixtures.BaseVersion(bytes);

        var endOffset = CompactionFixtures.EventLineEnd(
            bytes,
            headerLength,
            atVersion - baseVersion
        );
        var segments = await _store.ListSegmentsAsync(actorId);
        var ordinal = segments.Count == 0 ? 1 : segments[^1].Ordinal + 1;

        var directory = Path.Combine(_root + "-segments", actorId.ToString("D"));
        Directory.CreateDirectory(directory);
        var path = Path.Combine(directory, $"seg-{ordinal:D8}.jsonl");
        var header = Encoding.UTF8.GetBytes(
            $"#!PASEG/1 actorId={actorId:D} ordinal={ordinal} from={baseVersion} to={atVersion} "
                + $"count={atVersion - baseVersion}\n"
        );
        var body = bytes.AsSpan((int)headerLength, (int)(endOffset - headerLength)).ToArray();
        await File.WriteAllBytesAsync(path, [.. header, .. body]);
    }

    protected override async Task ArrangeManifestAheadOfHotAsync(Guid actorId, ulong atVersion)
    {
        var hotPath = CompactionFixtures.FindHotPath(_root, actorId);
        var previous = await File.ReadAllBytesAsync(hotPath);

        var outcome = await _store.TryCompactAsync(actorId, atVersion);
        if (outcome != CompactOutcome.Compacted)
            throw new InvalidOperationException(
                $"fixture expected the normal cut to succeed, got {outcome}"
            );

        // Put the OLD hot bytes back: the manifest now leads the header (crash window ③→④).
        await File.WriteAllBytesAsync(hotPath, previous);
    }
}

/// <summary>The same conformance contract under <see cref="FileNameFormat.TypePrefix"/>.</summary>
[InheritsTests]
public sealed class JsonlCompactionConformanceTypePrefixTests : CompactedStreamStoreConformanceBase
{
    private JsonlEventStore<ConformanceEvent> _store = null!;
    private string _root = string.Empty;

    protected override (
        IEventStore Store,
        ICompactedEventStore Compacted,
        IEventLogReader Reader,
        IEventLogTailReader Tail,
        IEventStoreSnapshot Snapshots
    ) Create()
    {
        _root = TestRoots.Create();
        _store = new JsonlEventStore<ConformanceEvent>(
            _root,
            new JsonlEventStoreOptions { FileNameFormat = FileNameFormat.TypePrefix }
        );
        return (_store, _store, _store, _store, _store);
    }

    protected override Task RemoveSnapshotAsync(Guid actorId)
    {
        var path = Path.Combine(_root + "-snapshots", actorId.ToString("D") + ".snap");
        if (File.Exists(path))
            File.Delete(path);
        return Task.CompletedTask;
    }

    protected override async Task ArrangeSegmentOrphanAsync(Guid actorId, ulong atVersion)
    {
        var hotPath = CompactionFixtures.FindHotPath(_root, actorId);
        var bytes = await File.ReadAllBytesAsync(hotPath);
        var headerLength = CompactionFixtures.HeaderLength(bytes);
        var baseVersion = CompactionFixtures.BaseVersion(bytes);

        var endOffset = CompactionFixtures.EventLineEnd(
            bytes,
            headerLength,
            atVersion - baseVersion
        );
        var segments = await _store.ListSegmentsAsync(actorId);
        var ordinal = segments.Count == 0 ? 1 : segments[^1].Ordinal + 1;

        var directory = Path.Combine(_root + "-segments", actorId.ToString("D"));
        Directory.CreateDirectory(directory);
        var path = Path.Combine(directory, $"seg-{ordinal:D8}.jsonl");
        var header = Encoding.UTF8.GetBytes(
            $"#!PASEG/1 actorId={actorId:D} ordinal={ordinal} from={baseVersion} to={atVersion} "
                + $"count={atVersion - baseVersion}\n"
        );
        var body = bytes.AsSpan((int)headerLength, (int)(endOffset - headerLength)).ToArray();
        await File.WriteAllBytesAsync(path, [.. header, .. body]);
    }

    protected override async Task ArrangeManifestAheadOfHotAsync(Guid actorId, ulong atVersion)
    {
        var hotPath = CompactionFixtures.FindHotPath(_root, actorId);
        var previous = await File.ReadAllBytesAsync(hotPath);

        var outcome = await _store.TryCompactAsync(actorId, atVersion);
        if (outcome != CompactOutcome.Compacted)
            throw new InvalidOperationException(
                $"fixture expected the normal cut to succeed, got {outcome}"
            );

        await File.WriteAllBytesAsync(hotPath, previous);
    }
}

/// <summary>
/// Byte-level fixture helpers shared by the JSONL compaction tests: the documented PASTREAM / PASEG
/// headers are parsed here independently of the store's own helpers, so a fixture cannot agree with a
/// broken encoder by construction.
/// </summary>
internal static class CompactionFixtures
{
    internal static string FindHotPath(string root, Guid actorId)
    {
        var marker = actorId.ToString("D");
        var matches = Directory
            .GetFiles(root, "*.jsonl")
            .Where(path => Path.GetFileName(path).Contains(marker, StringComparison.Ordinal))
            .ToArray();
        return matches.Length == 1
            ? matches[0]
            : throw new InvalidOperationException(
                $"expected exactly one hot file for {marker}, found {matches.Length}"
            );
    }

    /// <summary>Bytes occupied by the PASTREAM header line: 0 for an uncompacted stream.</summary>
    internal static int HeaderLength(byte[] bytes)
    {
        if (bytes.Length == 0 || bytes[0] != (byte)'#')
            return 0;

        var newline = Array.IndexOf(bytes, (byte)'\n');
        if (newline < 0)
            throw new InvalidDataException("header line is not terminated");

        return newline + 1;
    }

    internal static ulong BaseVersion(byte[] bytes)
    {
        var headerLength = HeaderLength(bytes);
        if (headerLength == 0)
            return 0;

        var line = Encoding.UTF8.GetString(bytes, 0, headerLength).TrimEnd('\n');
        foreach (var token in line.Split(' '))
        {
            if (token.StartsWith("base=", StringComparison.Ordinal))
                return ulong.Parse(token[5..], System.Globalization.CultureInfo.InvariantCulture);
        }

        throw new InvalidDataException($"no base token in header '{line}'");
    }

    /// <summary>
    /// The byte offset just past the <paramref name="eventCount"/>-th complete, non-blank line after
    /// <paramref name="start"/>. This is the raw hot prefix a cut moves into the segment.
    /// </summary>
    internal static long EventLineEnd(byte[] bytes, int start, ulong eventCount)
    {
        var position = start;
        var counted = 0UL;
        while (position < bytes.Length)
        {
            var newline = Array.IndexOf(bytes, (byte)'\n', position);
            if (newline < 0)
                break;

            var blank = true;
            for (var i = position; i < newline; i++)
            {
                if (bytes[i] is not ((byte)' ' or (byte)'\t' or (byte)'\r'))
                {
                    blank = false;
                    break;
                }
            }

            position = newline + 1;
            if (blank)
                continue;

            counted++;
            if (counted == eventCount)
                return position;
        }

        throw new InvalidDataException(
            $"stream holds fewer than {eventCount} events from offset {start}"
        );
    }

    /// <summary>
    /// The first byte of the <paramref name="eventCount"/>-th complete, non-blank line after
    /// <paramref name="start"/>: the byte a cut starts the tail at (blank lines before it belong to
    /// the archived prefix).
    /// </summary>
    internal static long EventLineStart(byte[] bytes, int start, ulong eventCount)
    {
        var position = start;
        var counted = 0UL;
        while (position < bytes.Length)
        {
            var newline = Array.IndexOf(bytes, (byte)'\n', position);
            if (newline < 0)
                break;

            var blank = true;
            for (var i = position; i < newline; i++)
            {
                if (bytes[i] is not ((byte)' ' or (byte)'\t' or (byte)'\r'))
                {
                    blank = false;
                    break;
                }
            }

            if (!blank)
            {
                counted++;
                if (counted == eventCount)
                    return position;
            }

            position = newline + 1;
        }

        throw new InvalidDataException(
            $"stream holds fewer than {eventCount} events from offset {start}"
        );
    }
}

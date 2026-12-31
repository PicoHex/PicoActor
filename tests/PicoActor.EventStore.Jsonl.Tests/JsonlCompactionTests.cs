namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// JSONL-specific compaction guarantees: the PASTREAM header bytes, calibration/tail-mark invalidation,
/// raw segment byte fidelity, archive boundary, damaged manifest refusal and the concurrency stress.
/// The portable semantics live in <see cref="JsonlCompactionConformanceTests"/>.
/// </summary>
public sealed class JsonlCompactionTests
{
    private static string HotPath(string root, Guid id) =>
        Path.Combine(root, id.ToString("D") + ".jsonl");

    private static string SegmentDirectory(string root, Guid id) =>
        Path.Combine(root + "-segments", id.ToString("D"));

    private static string SegmentPath(string root, Guid id, int ordinal) =>
        Path.Combine(SegmentDirectory(root, id), $"seg-{ordinal:D8}.jsonl");

    private static string ManifestPath(string root, Guid id) =>
        Path.Combine(SegmentDirectory(root, id), "manifest.json");

    private static string MarkPath(string root, Guid id) =>
        Path.Combine(root + "-marks", id.ToString("D") + ".mark");

    private static Task<Guid> SeedAsync(IEventStore store, params IEvent[] events) =>
        SeedWithIdAsync(store, Guid.NewGuid(), events);

    private static async Task<Guid> SeedWithIdAsync(
        IEventStore store,
        Guid id,
        params IEvent[] events
    )
    {
        await store.AppendAsync(id, 0, events);
        return id;
    }

    private static async Task<Guid> SeedDeltasAsync(IEventStore store, int from, int to)
    {
        var events = new List<IEvent>(to - from + 1);
        for (var delta = from; delta <= to; delta++)
            events.Add(new SSnapshotAdded(delta));
        return await SeedAsync(store, [.. events]);
    }

    [Test, Timeout(30000)]
    public async Task Header_AbsentBeforeCut_PresentAfterFirstCut_AndCorruptHeaderThrows(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = await SeedDeltasAsync(store, 1, 5);
        var hotPath = HotPath(temp.Root, id);

        var before = await File.ReadAllBytesAsync(hotPath, cancellationToken);
        await Assert.That(before[0]).IsEqualTo((byte)'{');

        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, BitConverter.GetBytes(6)));
        await Assert
            .That(await ((ICompactedEventStore)store).TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);

        var after = await File.ReadAllBytesAsync(hotPath, cancellationToken);
        var firstNewline = Array.IndexOf(after, (byte)'\n');
        var headerLine = Encoding.UTF8.GetString(after, 0, firstNewline + 1);
        await Assert.That(headerLine).IsEqualTo("#!PASTREAM/1 base=3 kind=SSnapshotAdded\n");

        // A damaged header is loud in every read member, never a silent misnumbering.
        var corrupt = Encoding.UTF8.GetBytes(
            "#!PASTREAM/1 base=oops kind=SSnapshotAdded\n"
                + "{\"$type\":\"ss-added\",\"Delta\":4}\n"
        );
        await File.WriteAllBytesAsync(hotPath, corrupt, cancellationToken);
        await Assert.That(async () => await store.LoadAsync(id)).Throws<InvalidDataException>();
        await Assert
            .That(async () => await store.GetVersionAsync(id))
            .Throws<InvalidDataException>();
        await Assert.That(async () => await store.OpenAsync(id, 1)).Throws<InvalidDataException>();
        await Assert
            .That(async () => await store.ReadTailAsync(id, 1))
            .Throws<InvalidDataException>();

        // A header line without its terminator is the same refusal.
        var unterminated = Encoding.UTF8.GetBytes("#!PASTREAM/1 base=3 kind=SSnapshotAdded");
        await File.WriteAllBytesAsync(hotPath, unterminated, cancellationToken);
        await Assert
            .That(async () => await store.GetVersionAsync(id))
            .Throws<InvalidDataException>();
    }

    [Test, Timeout(15000)]
    public async Task HeaderKind_WithBacktickAndPlus_EscapesAndRoundTrips(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        const string kind = "Box`1+Nested";
        var bytes = JsonlStreamHeader.Encode(42, kind);

        await Assert.That(bytes[^1]).IsEqualTo((byte)'\n');
        await using var stream = new MemoryStream(bytes, writable: false);
        var header = JsonlStreamHeader.ReadAtStart(stream);

        await Assert.That(header.BaseVersion).IsEqualTo(42UL);
        await Assert.That(header.Kind).IsEqualTo(kind);
        await Assert.That(header.Length).IsEqualTo(bytes.Length);
        await Assert.That(stream.Position).IsEqualTo(bytes.Length);

        // The escaped spelling is URL-encoding, so a space or a newline can never split the line.
        var text = Encoding.UTF8.GetString(bytes);
        await Assert.That(text.Contains("Box%601%2BNested", StringComparison.Ordinal)).IsTrue();
    }

    [Test, Timeout(30000)]
    public async Task Calibration_OldSnapshotOffsetRefusedAfterCut_ThenNewSnapshotUsesOffsetFastPath(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var logger = new RecordingLogger();
        var store = new JsonlEventStore<ConformanceEvent>(
            temp.Root,
            new JsonlEventStoreOptions { Logger = logger }
        );
        var id = await SeedDeltasAsync(store, 1, 3);

        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbeCounterPayload(6)));
        var beforeCut = await store.LoadSnapshotAsync(id);
        await Assert.That(beforeCut).IsNotNull();
        await Assert.That(beforeCut!.StreamOffset).IsGreaterThan(0L);
        await Assert.That(beforeCut.StreamLength).IsEqualTo(beforeCut.StreamOffset);

        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, ProbeCounterPayload(6)));
        await ((ICompactedEventStore)store).TryCompactAsync(id, 3);

        var afterCut = await store.LoadSnapshotAsync(id);
        await Assert.That(afterCut).IsNotNull();
        await Assert.That(afterCut!.Version).IsEqualTo(3UL);
        await Assert.That(afterCut.StreamOffset).IsEqualTo(0L);
        await Assert.That(afterCut.StreamLength).IsEqualTo(0L);
        await Assert
            .That(
                logger.Messages.Any(message =>
                    message.Contains("Ignoring the byte offset", StringComparison.Ordinal)
                )
            )
            .IsTrue();

        // A snapshot taken on the NEW file gets a fresh, valid calibration.
        await Assert.That(await store.AppendAsync(id, 3, [new SSnapshotAdded(4)])).IsEqualTo(4UL);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(4, ProbeCounterPayload(10)));
        var fresh = await store.LoadSnapshotAsync(id);
        await Assert.That(fresh).IsNotNull();
        await Assert.That(fresh!.StreamOffset).IsGreaterThan(0L);
        await Assert.That(fresh.StreamLength).IsEqualTo(fresh.StreamOffset);

        // A fresh store instance reads the calibration off disk and the rebuild SEEKS to it.
        var restarted = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var system = new ActorSystem(
            new ActorSystemOptions { EventStore = restarted, SnapshotEveryNEvents = null }
        );
        system.Register<ProbeCounter>(
            command => new ProbeCounter((ProbeCreate)command),
            () => new ProbeCounter()
        );
        try
        {
            var rebuilt = await system.GetAsync<ProbeCounter>(id);
            await Assert.That(rebuilt).IsNotNull();
            await Assert.That(rebuilt!.Value).IsEqualTo(10);
            await Assert.That(rebuilt.Version).IsEqualTo(4UL);
            await Assert.That(rebuilt.MutateCalls).IsEqualTo(0);
            await Assert.That(restarted.OffsetOpens).IsEqualTo(1L);
        }
        finally
        {
            await system.StopAllAsync();
        }
    }

    private static byte[] ProbeCounterPayload(int value)
    {
        var payload = new byte[5];
        payload[0] = 0x51;
        BitConverter.TryWriteBytes(payload.AsSpan(1), value);
        return payload;
    }

    [Test, Timeout(30000)]
    public async Task TailMark_DeletedByCut_OldMarkRejected_NextAppendRewritesMark(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = await SeedDeltasAsync(store, 1, 5);
        var markPath = MarkPath(temp.Root, id);
        await Assert.That(File.Exists(markPath)).IsTrue();
        var oldMark = await File.ReadAllBytesAsync(markPath, cancellationToken);

        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, BitConverter.GetBytes(6)));
        await ((ICompactedEventStore)store).TryCompactAsync(id, 3);

        // The cut removes the mark and forgets the bucket that remembered it.
        await Assert.That(File.Exists(markPath)).IsFalse();

        // A stale mark put back by hand (crash leftover) is refused by its witness and costs a scan.
        await File.WriteAllBytesAsync(markPath, oldMark, cancellationToken);
        var tail = await store.ReadTailAsync(id, 100);
        await Assert.That(tail).IsNotNull();
        await Assert.That(tail!.End).IsEqualTo(5UL);
        await Assert.That(await store.GetVersionAsync(id)).IsEqualTo(5UL);

        // The next append rewrites the mark on the NEW file with the absolute version.
        await Assert.That(await store.AppendAsync(id, 5, [new SSnapshotAdded(6)])).IsEqualTo(6UL);
        await Assert.That(File.Exists(markPath)).IsTrue();
        await Assert.That(JsonlTailMark.TryRead(markPath, out var mark)).IsTrue();
        await Assert.That(mark.Version).IsEqualTo(6UL);
        var one = await store.ReadTailAsync(id, 1);
        await Assert.That(one).IsNotNull();
        await Assert.That(one!.End).IsEqualTo(6UL);
        await Assert.That(one.Events.Count).IsEqualTo(1);
    }

    [Test, Timeout(30000)]
    public async Task OrphanSegment_MismatchedHeader_Throws_AndTmpResidueIsIgnored(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 5);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, BitConverter.GetBytes(6)));

        var directory = SegmentDirectory(temp.Root, id);
        Directory.CreateDirectory(directory);
        var path = SegmentPath(temp.Root, id, 1);
        var wrongHeader = Encoding.UTF8.GetBytes(
            $"#!PASEG/1 actorId={id:D} ordinal=1 from=0 to=4 count=4\n"
        );
        await File.WriteAllBytesAsync(path, wrongHeader, cancellationToken);

        await Assert
            .That(async () => await compacted.TryCompactAsync(id, 3))
            .Throws<InvalidOperationException>();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(5);
        await Assert.That((await compacted.ListSegmentsAsync(id)).Count).IsEqualTo(0);

        // Remove the mismatching orphan and leave temp residue behind: it must be ignored.
        File.Delete(path);
        await File.WriteAllTextAsync(
            Path.Combine(directory, "seg-00000001.jsonl.orphan.tmp"),
            "garbage",
            cancellationToken
        );
        await File.WriteAllTextAsync(
            Path.Combine(directory, "manifest.json.stale.tmp"),
            "{}",
            cancellationToken
        );

        await Assert
            .That(await compacted.TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);
        var segments = await compacted.ListSegmentsAsync(id);
        await Assert.That(segments.Count).IsEqualTo(1);
        var events = await compacted.ReadSegmentAsync(id, 1);
        await Assert.That(events).IsNotNull();
        await Assert.That(events!.Count).IsEqualTo(3);
    }

    [Test, Timeout(30000)]
    public async Task SegmentBody_IsRawHotSlice_WithBlankLines_TornTailDropped(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = await SeedDeltasAsync(store, 1, 5);
        var hotPath = HotPath(temp.Root, id);

        // Recompose the stream with blank lines between events and a torn tail at the end.
        var raw = Encoding.UTF8.GetString(await File.ReadAllBytesAsync(hotPath, cancellationToken));
        var lines = raw.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var composed = Encoding.UTF8.GetBytes(
            string.Join("\n   \n\t\n", lines.Take(1))
                + "\n   \n\t\n"
                + lines[1]
                + "\n\n"
                + lines[2]
                + "\n\n"
                + lines[3]
                + "\n"
                + lines[4]
                + "\n"
                + "{\"$type\":\"ss-added\",\"Del"
        );
        await File.WriteAllBytesAsync(hotPath, composed, cancellationToken);

        // A snapshot at version 3 (an uncompacted stream has no header yet).
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, BitConverter.GetBytes(6)));

        var oldBytes = await File.ReadAllBytesAsync(hotPath, cancellationToken);
        // The archived prefix ends at the END of version 3's line (after its newline); blank lines
        // that follow it are raw tail bytes and travel with the hot slice.
        var prefixEnd = CompactionFixtures.EventLineEnd(oldBytes, 0, 3);
        var event5End = CompactionFixtures.EventLineEnd(oldBytes, 0, 5);

        await Assert
            .That(await ((ICompactedEventStore)store).TryCompactAsync(id, 3))
            .IsEqualTo(CompactOutcome.Compacted);

        // The segment body is the raw hot slice, blank lines included, nothing re-encoded.
        var segmentPath = SegmentPath(temp.Root, id, 1);
        var segmentBytes = await File.ReadAllBytesAsync(segmentPath, cancellationToken);
        var segmentHeaderEnd = Array.IndexOf(segmentBytes, (byte)'\n') + 1;
        var expectedBody = oldBytes.AsSpan(0, (int)prefixEnd).ToArray();
        var actualBody = segmentBytes.AsSpan(segmentHeaderEnd).ToArray();
        await Assert.That(actualBody.SequenceEqual(expectedBody)).IsTrue();

        // The torn tail is in neither the segment nor the rewritten hot stream.
        var torn = Encoding.UTF8.GetBytes("\"Delta\":9999");
        await Assert.That(IndexIn(actualBody, torn)).IsEqualTo(-1);

        var newHot = await File.ReadAllBytesAsync(hotPath, cancellationToken);
        await Assert.That(newHot[0]).IsEqualTo((byte)'#');
        await Assert.That(newHot[^1]).IsEqualTo((byte)'\n');
        await Assert.That(IndexIn(newHot, torn)).IsEqualTo(-1);
        var newHeaderEnd = Array.IndexOf(newHot, (byte)'\n') + 1;
        await Assert
            .That(
                newHot
                    .AsSpan(newHeaderEnd)
                    .SequenceEqual(oldBytes.AsSpan((int)prefixEnd, (int)(event5End - prefixEnd)))
            )
            .IsTrue();

        var hot = await store.LoadAsync(id);
        await Assert
            .That(hot.Select(e => ((SSnapshotAdded)e).Delta).SequenceEqual(new[] { 4, 5 }))
            .IsTrue();
        var segment = await ((ICompactedEventStore)store).ReadSegmentAsync(id, 1);
        await Assert.That(segment).IsNotNull();
        await Assert
            .That(segment!.Select(e => ((SSnapshotAdded)e).Delta).SequenceEqual(new[] { 1, 2, 3 }))
            .IsTrue();
        var full = await ((ICompactedEventStore)store).LoadFullHistoryAsync(id);
        await Assert.That(full).IsNotNull();
        await Assert
            .That(
                full!.Events.Select(e => ((SSnapshotAdded)e).Delta).SequenceEqual([1, 2, 3, 4, 5])
            )
            .IsTrue();
    }

    private static int IndexIn(byte[] haystack, byte[] needle)
    {
        for (var i = 0; i <= haystack.Length - needle.Length; i++)
        {
            if (haystack.AsSpan(i, needle.Length).SequenceEqual(needle))
                return i;
        }

        return -1;
    }

    [Test, Timeout(30000)]
    public async Task CompactedStream_ArchiveMovesHeaderAndSnapshot_KeepsSegments(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 5);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, BitConverter.GetBytes(6)));
        await compacted.TryCompactAsync(id, 3);

        var segmentPath = SegmentPath(temp.Root, id, 1);
        await Assert.That(File.Exists(segmentPath)).IsTrue();

        await Assert.That(await store.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        var coldFile = Path.Combine(temp.Root + "-archive", id.ToString("D") + ".jsonl");
        await Assert.That(File.Exists(coldFile)).IsTrue();
        await Assert.That(File.Exists(HotPath(temp.Root, id))).IsFalse();

        // Segments stay in the segment root — archiving moves only the hot stream and its snapshot.
        await Assert.That(File.Exists(segmentPath)).IsTrue();
        await Assert.That(File.Exists(ManifestPath(temp.Root, id))).IsTrue();
        var coldBytes = await File.ReadAllBytesAsync(coldFile, cancellationToken);
        await Assert
            .That(coldBytes[0] == (byte)'#' && CompactionFixtures.HeaderLength(coldBytes) > 0)
            .IsTrue();

        await Assert
            .That(await compacted.TryCompactAsync(id, 4))
            .IsEqualTo(CompactOutcome.NotFound);
        await Assert.That(await store.ListArchivedAsync(nameof(SSnapshotAdded))).Contains(id);

        await Assert.That(await store.TryRestoreAsync(id)).IsTrue();
        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(3UL);
        var segments = await compacted.ListSegmentsAsync(id);
        await Assert.That(segments.Count).IsEqualTo(1);
        var full = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(full).IsNotNull();
        await Assert
            .That(
                full!.Events.Select(e => ((SSnapshotAdded)e).Delta).SequenceEqual([1, 2, 3, 4, 5])
            )
            .IsTrue();
        var snapshot = await store.LoadSnapshotAsync(id);
        await Assert.That(snapshot).IsNotNull();
        await Assert.That(snapshot!.Version).IsEqualTo(3UL);
    }

    [Test, Timeout(30000)]
    public async Task CorruptManifest_TruncatedOrNonContiguous_ThrowsInvalidOperation(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var compacted = (ICompactedEventStore)store;
        var id = await SeedDeltasAsync(store, 1, 5);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, BitConverter.GetBytes(6)));
        await compacted.TryCompactAsync(id, 3);
        var manifestPath = ManifestPath(temp.Root, id);

        // (a) truncated JSON
        await File.WriteAllTextAsync(
            manifestPath,
            "{\"format\":1,\"actorId\":\"",
            cancellationToken
        );
        await Assert
            .That(async () => await compacted.ListSegmentsAsync(id))
            .Throws<InvalidOperationException>();
        await Assert
            .That(async () => await compacted.LoadFullHistoryAsync(id))
            .Throws<InvalidOperationException>();
        await Assert
            .That(async () => await compacted.TryCompactAsync(id, 4))
            .Throws<InvalidOperationException>();
        await Assert
            .That(async () => await compacted.ReadSegmentAsync(id, 1))
            .Throws<InvalidOperationException>();
        // The hot header is still readable; a damaged manifest never breaks the hot slice.
        await Assert.That(await store.GetVersionAsync(id)).IsEqualTo(5UL);

        // (b) non-contiguous segments (a gap)
        await File.WriteAllTextAsync(
            manifestPath,
            $"{{\"format\":1,\"actorId\":\"{id:D}\",\"baseVersion\":3,\"streamKind\":\"SSnapshotAdded\","
                + "\"segments\":[{\"ordinal\":1,\"fromVersion\":0,\"toVersion\":3},"
                + "{\"ordinal\":2,\"fromVersion\":4,\"toVersion\":5}]}",
            cancellationToken
        );
        await Assert
            .That(async () => await compacted.ListSegmentsAsync(id))
            .Throws<InvalidOperationException>();
        await Assert
            .That(async () => await compacted.LoadFullHistoryAsync(id))
            .Throws<InvalidOperationException>();
        await Assert
            .That(async () => await compacted.TryCompactAsync(id, 4))
            .Throws<InvalidOperationException>();

        // (c) a manifest entry that disagrees with the segment file's own header
        var validManifest = new JsonlSegmentManifest(
            id,
            3,
            nameof(SSnapshotAdded),
            [new SegmentManifestEntry(1, 0, 3)]
        );
        await File.WriteAllBytesAsync(
            manifestPath,
            JsonlSegmentManifest.Encode(validManifest),
            cancellationToken
        );
        var segmentPath = SegmentPath(temp.Root, id, 1);
        var segmentBytes = await File.ReadAllBytesAsync(segmentPath, cancellationToken);
        var headerEnd = Array.IndexOf(segmentBytes, (byte)'\n') + 1;
        var lyingHeader = Encoding.UTF8.GetBytes(
            $"#!PASEG/1 actorId={id:D} ordinal=1 from=0 to=4 count=4\n"
        );
        await File.WriteAllBytesAsync(
            segmentPath,
            [.. lyingHeader, .. segmentBytes.AsSpan(headerEnd).ToArray()],
            cancellationToken
        );
        await Assert
            .That(async () => await compacted.ReadSegmentAsync(id, 1))
            .Throws<InvalidOperationException>();
        await Assert
            .That(async () => await compacted.LoadFullHistoryAsync(id))
            .Throws<InvalidOperationException>();
    }

    [Test, Timeout(90000)]
    public async Task ConcurrentAppendCompactSliceAndFullHistory_StaysContiguous_AcrossLockEviction(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(
            temp.Root,
            new JsonlEventStoreOptions { MaxAggregateLocks = 1 }
        );
        var compacted = (ICompactedEventStore)store;
        var reader = (IEventLogReader)store;
        var id = await SeedDeltasAsync(store, 1, 5);
        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, BitConverter.GetBytes(6)));

        // A second aggregate forces the bounded gate table to evict between operations, which
        // must cost a re-scan and never correctness.
        var otherId = await SeedDeltasAsync(store, 1, 1);
        ulong otherExpected = 1;

        var appendTask = Task.Run(async () =>
        {
            for (var expected = 5UL; expected < 15UL; expected++)
            {
                var version = await store.AppendAsync(
                    id,
                    expected,
                    [new SSnapshotAdded((int)expected + 1)]
                );
                if (version != expected + 1)
                    throw new InvalidOperationException($"append produced {version}");

                var otherVersion = await store.AppendAsync(
                    otherId,
                    otherExpected,
                    [new SSnapshotAdded((int)otherExpected + 1)]
                );
                otherExpected = otherVersion;
            }
        });

        var cutTask = Task.Run(async () =>
        {
            for (var round = 0; round < 10; round++)
            {
                var outcome = await compacted.TryCompactAsync(id, 3);
                if (
                    round == 0
                    && outcome != CompactOutcome.Compacted
                    && outcome != CompactOutcome.AlreadyCompacted
                )
                    throw new InvalidOperationException($"unexpected cut outcome {outcome}");
                if (round > 0 && outcome != CompactOutcome.AlreadyCompacted)
                    throw new InvalidOperationException($"unexpected repeat outcome {outcome}");
            }
        });

        var readTask = Task.Run(async () =>
        {
            for (var round = 0; round < 40; round++)
            {
                var slice = await compacted.LoadSliceAsync(id);
                if (
                    slice is null
                    || slice.EndVersion != slice.BaseVersion + (ulong)slice.Events.Count
                )
                    throw new InvalidOperationException("slice invariant broken");
                AssertContiguousDeltas(slice.Events, (int)slice.BaseVersion + 1);

                var full = await compacted.LoadFullHistoryAsync(id);
                if (
                    full is null
                    || full.BaseVersion != 0
                    || full.EndVersion != (ulong)full.Events.Count
                )
                    throw new InvalidOperationException("full-history invariant broken");
                AssertContiguousDeltas(full.Events, 1);

                var version = await reader.GetVersionAsync(id);
                if (version != full.EndVersion)
                    throw new InvalidOperationException("version disagrees with full history");
            }
        });

        await Task.WhenAll(appendTask, cutTask, readTask);

        await Assert.That(await compacted.GetBaseVersionAsync(id)).IsEqualTo(3UL);
        await Assert.That(otherExpected).IsEqualTo(11UL);
        var finalSlice = await compacted.LoadSliceAsync(id);
        await Assert.That(finalSlice).IsNotNull();
        await Assert.That(finalSlice!.BaseVersion).IsEqualTo(3UL);
        await Assert.That(finalSlice.EndVersion).IsEqualTo(15UL);
        await Assert.That(finalSlice.Events.Count).IsEqualTo(12);
        await Assert.That(await reader.GetVersionAsync(id)).IsEqualTo(15UL);
        var finalFull = await compacted.LoadFullHistoryAsync(id);
        await Assert.That(finalFull).IsNotNull();
        await Assert.That(finalFull!.EndVersion).IsEqualTo(15UL);
        await Assert.That(finalFull.Events.Count).IsEqualTo(15);
        await Assert.That(await reader.GetVersionAsync(otherId)).IsEqualTo(otherExpected);
    }

    private static void AssertContiguousDeltas(IReadOnlyList<IEvent> events, int firstDelta)
    {
        for (var i = 0; i < events.Count; i++)
        {
            if (events[i] is not SSnapshotAdded added || added.Delta != firstDelta + i)
                throw new InvalidOperationException(
                    $"event at index {i} is {events[i]} but delta {firstDelta + i} was expected"
                );
        }
    }
}

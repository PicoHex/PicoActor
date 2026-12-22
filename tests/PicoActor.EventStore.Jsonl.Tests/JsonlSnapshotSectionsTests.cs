namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// THE SEGMENTED SNAPSHOT — the on-demand read side.
/// <para>
/// A snapshot written as SECTIONS gets a directory: one entry per section chunk, saying its kind and
/// its byte range in the file. A reader reads the small header + directory and then seeks to only the
/// section (or the chunk of it) it needs, instead of reading the whole payload. The whole-payload read
/// (<see cref="PicoActor.Abs.IEventStoreSnapshot.LoadSnapshotAsync"/>) still sees the concatenation of
/// the sections in order, byte-for-byte what an <see cref="PicoActor.Abs.ActorSnapshot"/> would have
/// carried, and an OLD single-payload snapshot file still decodes to the same header shape (one
/// section of kind 0) so an upgrade never has to fall back to a full replay.
/// </para>
/// </summary>
public sealed class JsonlSnapshotSectionsTests
{
    private static string SnapshotPath(string root, Guid id) =>
        Path.Combine(root + "-snapshots", id.ToString("D") + ".snap");

    private static async Task WriteRawSnapshotAsync(string root, Guid id, byte[] bytes)
    {
        Directory.CreateDirectory(root + "-snapshots");
        await File.WriteAllBytesAsync(SnapshotPath(root, id), bytes);
    }

    // ═══════════════════════════════════════════════════════════════
    // The segmented write + on-demand read
    // ═══════════════════════════════════════════════════════════════

    [Test, Timeout(15000)]
    public async Task Snapshot_Sections_RoundTrip_ReadsOneSectionOrChunk(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();

        var head = new byte[] { 1, 2, 3 };
        var ledgerChunk1 = new byte[] { 10, 11, 12, 13 };
        var ledgerChunk2 = new byte[] { 14, 15 };

        await store.SaveSnapshotAsync(
            id,
            new ActorSnapshotSections(
                9,
                [
                    new ActorSnapshotSection(1, head),
                    new ActorSnapshotSection(2, ledgerChunk1),
                    new ActorSnapshotSection(2, ledgerChunk2),
                ]
            )
        );

        // The OLD whole-payload read still works: the payload is the sections concatenated IN ORDER.
        var whole = await store.LoadSnapshotAsync(id);
        await Assert.That(whole).IsNotNull();
        await Assert.That(whole!.Version).IsEqualTo(9UL);
        await Assert
            .That(whole.Payload.SequenceEqual(new byte[] { 1, 2, 3, 10, 11, 12, 13, 14, 15 }))
            .IsTrue();

        // The HEADER is the small read: version and the directory, not the payload.
        var header = await store.LoadSnapshotHeaderAsync(id);
        await Assert.That(header).IsNotNull();
        await Assert.That(header!.Version).IsEqualTo(9UL);
        await Assert.That(header.Sections.Count).IsEqualTo(3);
        await Assert.That(header.Sections[0].Kind).IsEqualTo(1);
        await Assert.That(header.Sections[0].Length).IsEqualTo(3L);
        await Assert.That(header.Sections[1].Kind).IsEqualTo(2);
        await Assert.That(header.Sections[1].Length).IsEqualTo(4L);
        await Assert.That(header.Sections[2].Kind).IsEqualTo(2);
        await Assert.That(header.Sections[2].Length).IsEqualTo(2L);

        // The directory points INTO THE FILE: the first chunk starts right after the header (44) and
        // the 3 directory entries (3 * 24 = 72), and the chunks follow each other.
        await Assert.That(header.Sections[0].Offset).IsEqualTo(44L + 3 * 24);
        await Assert.That(header.Sections[1].Offset).IsEqualTo(44L + 3 * 24 + 3);
        await Assert.That(header.Sections[2].Offset).IsEqualTo(44L + 3 * 24 + 3 + 4);

        // A WHOLE SECTION read: every chunk of that kind, concatenated.
        await Assert
            .That((await store.LoadSnapshotSectionAsync(id, 1))!.SequenceEqual(head))
            .IsTrue();
        await Assert
            .That(
                (await store.LoadSnapshotSectionAsync(id, 2))!.SequenceEqual(
                    new byte[] { 10, 11, 12, 13, 14, 15 }
                )
            )
            .IsTrue();

        // A CHUNK read: one directory entry, by index within its kind.
        await Assert
            .That((await store.LoadSnapshotChunkAsync(id, 2, 0))!.SequenceEqual(ledgerChunk1))
            .IsTrue();
        await Assert
            .That((await store.LoadSnapshotChunkAsync(id, 2, 1))!.SequenceEqual(ledgerChunk2))
            .IsTrue();
        await Assert.That(await store.LoadSnapshotChunkAsync(id, 2, 2)).IsNull();
        await Assert.That(await store.LoadSnapshotChunkAsync(id, 1, 1)).IsNull();

        // Absent kind / absent snapshot: null, never an exception.
        await Assert.That(await store.LoadSnapshotSectionAsync(id, 3)).IsNull();
        await Assert.That(await store.LoadSnapshotChunkAsync(id, 3, 0)).IsNull();
        await Assert.That(await store.LoadSnapshotHeaderAsync(Guid.NewGuid())).IsNull();
        await Assert.That(await store.LoadSnapshotSectionAsync(Guid.NewGuid(), 1)).IsNull();
        await Assert.That(await store.LoadSnapshotChunkAsync(Guid.NewGuid(), 1, 0)).IsNull();
    }

    [Test, Timeout(15000)]
    public async Task Snapshot_Sections_EmptyPayload_SectionIsReadableAsEmpty(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();

        // A zero-length section is a legitimate section (an empty ledger): its header entry must be
        // readable, and reading it answers an EMPTY array — not null ("no such section").
        await store.SaveSnapshotAsync(
            id,
            new ActorSnapshotSections(
                4,
                [new ActorSnapshotSection(7, []), new ActorSnapshotSection(8, [42])]
            )
        );

        var header = await store.LoadSnapshotHeaderAsync(id);
        await Assert.That(header).IsNotNull();
        await Assert.That(header!.Sections.Count).IsEqualTo(2);
        await Assert.That(header.Sections[0].Length).IsEqualTo(0L);

        var empty = await store.LoadSnapshotSectionAsync(id, 7);
        await Assert.That(empty).IsNotNull();
        await Assert.That(empty!.Length).IsEqualTo(0);
        var emptyChunk = await store.LoadSnapshotChunkAsync(id, 7, 0);
        await Assert.That(emptyChunk).IsNotNull();
        await Assert.That(emptyChunk!.Length).IsEqualTo(0);
    }

    [Test, Timeout(15000)]
    public async Task Snapshot_Sections_AreSeenByIdANewStoreInstance_AndLoadSnapshotStillConcatenates(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var id = Guid.NewGuid();
        var writer = new JsonlEventStore<ConformanceEvent>(temp.Root);

        await writer.SaveSnapshotAsync(
            id,
            new ActorSnapshotSections(
                6,
                [new ActorSnapshotSection(-5, [0xAA, 0xBB]), new ActorSnapshotSection(5, [0xCC])]
            )
        );

        // A FRESH store instance (no shared state): the read side is the file, no more.
        var reader = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var header = await reader.LoadSnapshotHeaderAsync(id);
        await Assert.That(header).IsNotNull();
        await Assert.That(header!.Version).IsEqualTo(6UL);
        await Assert.That(header.Sections[0].Kind).IsEqualTo(-5);
        await Assert.That(header.Sections[1].Kind).IsEqualTo(5);
        await Assert
            .That(
                (await reader.LoadSnapshotSectionAsync(id, -5))!.SequenceEqual(
                    new byte[] { 0xAA, 0xBB }
                )
            )
            .IsTrue();

        // LoadSnapshotAsync sees the same concatenation as before: sections in ORDER.
        var whole = await reader.LoadSnapshotAsync(id);
        await Assert.That(whole!.Payload.SequenceEqual(new byte[] { 0xAA, 0xBB, 0xCC })).IsTrue();
    }

    // ═══════════════════════════════════════════════════════════════
    // LEGACY single-payload snapshots still read
    // ═══════════════════════════════════════════════════════════════

    [Test, Timeout(15000)]
    public async Task Snapshot_LegacyFortyFourByteFile_ReadsThroughTheSectionApi_AsOneKind0Section(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        var payload = new byte[] { 9, 8, 7, 6, 5 };

        // What a PREVIOUS release wrote: the 44-byte single-payload layout ("PASJ").
        await WriteRawSnapshotAsync(
            temp.Root,
            id,
            JsonlSnapshotFile.Encode(
                11,
                payload,
                new SnapshotCalibration(StreamLength: 40, StreamOffset: 40, 0)
            )
        );

        // The compatibility path: the whole-payload read still answers.
        var whole = await store.LoadSnapshotAsync(id);
        await Assert.That(whole).IsNotNull();
        await Assert.That(whole!.Version).IsEqualTo(11UL);
        await Assert.That(whole.Payload.SequenceEqual(payload)).IsTrue();

        // ... and so does the header: an old single-payload snapshot is ONE section of kind 0.
        var header = await store.LoadSnapshotHeaderAsync(id);
        await Assert.That(header).IsNotNull();
        await Assert.That(header!.Version).IsEqualTo(11UL);
        await Assert.That(header.Sections.Count).IsEqualTo(1);
        await Assert.That(header.Sections[0].Kind).IsEqualTo(ActorSnapshotHeader.LegacySectionKind);
        await Assert.That(header.Sections[0].Offset).IsEqualTo(44L);
        await Assert.That(header.Sections[0].Length).IsEqualTo(payload.Length);
        await Assert.That(header.StreamLength).IsEqualTo(40L);
        await Assert.That(header.StreamOffset).IsEqualTo(40L);

        await Assert
            .That((await store.LoadSnapshotSectionAsync(id, 0))!.SequenceEqual(payload))
            .IsTrue();
        await Assert
            .That((await store.LoadSnapshotChunkAsync(id, 0, 0))!.SequenceEqual(payload))
            .IsTrue();
        await Assert.That(await store.LoadSnapshotChunkAsync(id, 0, 1)).IsNull();
    }

    [Test, Timeout(15000)]
    public async Task Snapshot_LegacySixteenByteFile_ReadsThroughTheSectionApiToo(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        var payload = new byte[] { 1, 2, 3 };

        // The ORIGINAL 16-byte layout (magic + version + length + payload, no calibration).
        var legacy = new byte[16 + payload.Length];
        System.Text.Encoding.ASCII.GetBytes("PASJ").CopyTo(legacy, 0);
        BinaryPrimitives.WriteUInt64LittleEndian(legacy.AsSpan(4, 8), 3UL);
        BinaryPrimitives.WriteUInt32LittleEndian(legacy.AsSpan(12, 4), (uint)payload.Length);
        payload.CopyTo(legacy, 16);
        await WriteRawSnapshotAsync(temp.Root, id, legacy);

        var whole = await store.LoadSnapshotAsync(id);
        await Assert.That(whole).IsNotNull();
        await Assert.That(whole!.Version).IsEqualTo(3UL);
        await Assert.That(whole.Payload.SequenceEqual(payload)).IsTrue();
        await Assert.That(whole.StreamOffset).IsEqualTo(0L);

        var header = await store.LoadSnapshotHeaderAsync(id);
        await Assert.That(header).IsNotNull();
        await Assert.That(header!.Sections.Count).IsEqualTo(1);
        await Assert.That(header.Sections[0].Offset).IsEqualTo(16L);
        await Assert.That(header.Sections[0].Length).IsEqualTo(payload.Length);
        await Assert
            .That((await store.LoadSnapshotSectionAsync(id, 0))!.SequenceEqual(payload))
            .IsTrue();
    }

    // ═══════════════════════════════════════════════════════════════
    // A directory that cannot be believed is "no snapshot", never an exception
    // ═══════════════════════════════════════════════════════════════

    [Test, Timeout(15000)]
    public async Task Snapshot_SegmentedHeader_RejectsADirectoryThatCannotBeBelieved(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);

        // The same valid segmented file, then one field broken per copy.
        var valid = JsonlSnapshotFile.EncodeSegmented(
            2,
            [new ActorSnapshotSection(0, [1, 2, 3])],
            SnapshotCalibration.Unknown
        );

        // Section count the file cannot hold.
        var tooMany = (byte[])valid.Clone();
        BinaryPrimitives.WriteUInt32LittleEndian(tooMany.AsSpan(12, 4), 1_000_000);
        var tooManyId = Guid.NewGuid();
        await WriteRawSnapshotAsync(temp.Root, tooManyId, tooMany);

        // A chunk offset past the end of the file.
        var pastEnd = (byte[])valid.Clone();
        BinaryPrimitives.WriteUInt64LittleEndian(pastEnd.AsSpan(44 + 8, 8), 99_999);
        var pastEndId = Guid.NewGuid();
        await WriteRawSnapshotAsync(temp.Root, pastEndId, pastEnd);

        // A chunk length that runs past the end of the file.
        var tooLong = (byte[])valid.Clone();
        BinaryPrimitives.WriteUInt64LittleEndian(tooLong.AsSpan(44 + 16, 8), 99_999);
        var tooLongId = Guid.NewGuid();
        await WriteRawSnapshotAsync(temp.Root, tooLongId, tooLong);

        // Version 0 covers no events.
        var zeroVersion = (byte[])valid.Clone();
        BinaryPrimitives.WriteUInt64LittleEndian(zeroVersion.AsSpan(4, 8), 0UL);
        var zeroVersionId = Guid.NewGuid();
        await WriteRawSnapshotAsync(temp.Root, zeroVersionId, zeroVersion);

        foreach (var id in new[] { tooManyId, pastEndId, tooLongId, zeroVersionId })
        {
            await Assert.That(await store.LoadSnapshotHeaderAsync(id)).IsNull();
            await Assert.That(await store.LoadSnapshotSectionAsync(id, 0)).IsNull();
            await Assert.That(await store.LoadSnapshotChunkAsync(id, 0, 0)).IsNull();
            await Assert.That(await store.LoadSnapshotAsync(id)).IsNull();
        }
    }

    [Test, Timeout(15000)]
    public async Task Snapshot_SegmentedFile_OldReaderIsAnsweredNoSnapshot(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();

        await store.SaveSnapshotAsync(id, new ActorSnapshot(3, [1, 2]));

        var bytes = await File.ReadAllBytesAsync(SnapshotPath(temp.Root, id), cancellationToken);

        // What the PREVIOUS reader's check would derive from this file: the u32 at 12 is the section
        // COUNT now, and "length == file.Length - 16" must be false — so it answers "no snapshot"
        // (full replay, the documented degradation), never a payload of the wrong length.
        var count = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(12, 4));
        await Assert.That(bytes.Length - 16).IsNotEqualTo((int)count);
        await Assert.That(bytes[..4].SequenceEqual("PASJ"u8)).IsFalse();
        await Assert.That(bytes[..4].SequenceEqual("PAS2"u8)).IsTrue();
    }
}

namespace PicoActor.EventStore.Jsonl;

/// <summary>
/// The COMPACTION half of the JSONL store (<see cref="ICompactedEventStore"/>): bounded history by
/// moving a snapshot-covered prefix of the hot stream into immutable segment files and continuing
/// absolute version numbering above the persisted <c>#!PASTREAM/1</c> base version.
/// <para>
/// CRASH ORDER (the invariant behind every step): snapshot durable (precondition) -&gt; segment
/// temp+fsync+rename -&gt; manifest temp+fsync+rename -&gt; hot stream temp+fsync+rename. A crash before
/// the manifest update leaves an invisible orphan segment (adopted by the next same-version cut when its
/// header matches); a crash after the manifest update but before the hot rewrite leaves the manifest
/// leading the header — the header stays the hot authority for reads and the next cut self-heals the
/// hot rewrite. Nothing is ever lost or renumbered.
/// </para>
/// <para>
/// SERIALIZATION. Every member here takes the per-actor gate (<see cref="JsonlLockEntry.Gate"/>) that
/// appends, snapshot saves, archive/restore and other cuts take, so a cut can never interleave its
/// snapshot precondition check with a snapshot overwrite or fork the version numbering.
/// </para>
/// </summary>
public sealed partial class JsonlEventStore<TEventBase>
{
    // ═══════════════════════════════════════════════════════════
    // ICompactedEventStore — read ports
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public async ValueTask<ulong> GetBaseVersionAsync(Guid actorId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var path = ExistingPathFor(actorId);
            if (path is null)
                return 0UL;

            await using var stream = OpenRead(path);
            return JsonlStreamHeader.ReadAtStart(stream).BaseVersion;
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<EventStreamSlice?> LoadSliceAsync(
        Guid actorId,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var path = ExistingPathFor(actorId);
            if (path is null)
                return null;

            await using var stream = OpenRead(path);
            var header = JsonlStreamHeader.ReadAtStart(stream);
            var events = await LoadHotEventsAsync(stream, path, ct).ConfigureAwait(false);
            return new EventStreamSlice(
                header.BaseVersion,
                header.BaseVersion + (ulong)events.Count,
                events
            );
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<EventStreamSlice?> LoadFullHistoryAsync(
        Guid actorId,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var path = ExistingPathFor(actorId);
            if (path is null)
                return null;

            var manifest = ReadManifestCore(actorId);

            await using var stream = OpenRead(path);
            var header = JsonlStreamHeader.ReadAtStart(stream);

            var events = new List<IEvent>();
            if (header.BaseVersion > 0)
            {
                if (manifest is null)
                    throw new InvalidOperationException(
                        $"Aggregate '{actorId:D}' has baseVersion {header.BaseVersion} but no segment "
                            + "manifest: the archived prefix needed to reach version 1 is missing. "
                            + "Reconcile the segment directory before reading the full history."
                    );

                if (manifest.BaseVersion < header.BaseVersion)
                    throw new InvalidOperationException(
                        $"Aggregate '{actorId:D}': the segment manifest baseVersion "
                            + $"{manifest.BaseVersion} is behind the stream header baseVersion "
                            + $"{header.BaseVersion}. Reconcile the manifest and the hot stream by hand."
                    );

                // Only segments fully at/below the header's base are in effect. A segment listed with
                // ToVersion > base is the manifest-ahead crash window (its events are still in the hot
                // slice), so it is ignored here — reading it AND the hot slice would duplicate versions.
                ulong covered = 0;
                foreach (var segment in manifest.Segments)
                {
                    if (segment.ToVersion > header.BaseVersion)
                        break;

                    if (segment.FromVersion != covered)
                    {
                        throw new InvalidOperationException(
                            covered == 0
                                ? $"Aggregate '{actorId:D}': history gap — the first retained segment "
                                    + $"(ordinal {segment.Ordinal}) starts at version "
                                    + $"{segment.FromVersion}, so versions 1..{segment.FromVersion} are "
                                    + "no longer held by any retained segment (retention deleted them). "
                                    + "The full history cannot be reconstructed."
                                : $"Aggregate '{actorId:D}': history gap — segment ordinal "
                                    + $"{segment.Ordinal} starts at version {segment.FromVersion} but "
                                    + $"only versions through {covered} are covered so far."
                        );
                    }

                    var segmentEvents = await ReadSegmentCoreAsync(actorId, segment, ct)
                        .ConfigureAwait(false);
                    events.AddRange(segmentEvents);
                    covered = segment.ToVersion;
                }

                if (covered != header.BaseVersion)
                {
                    throw new InvalidOperationException(
                        $"Aggregate '{actorId:D}': history gap — retained segments cover versions "
                            + $"1..{covered} but the stream's baseVersion is {header.BaseVersion} "
                            + "(the archived prefix needed to reach the hot slice is missing). "
                            + "The full history cannot be reconstructed."
                    );
                }
            }

            var hot = await LoadHotEventsAsync(stream, path, ct).ConfigureAwait(false);
            events.AddRange(hot);

            var end = header.BaseVersion + (ulong)hot.Count;
            if ((ulong)events.Count != end)
                throw new InvalidOperationException(
                    $"Aggregate '{actorId:D}': the merged full history holds {events.Count} events but "
                        + $"the stream's absolute end version is {end}. Refusing to return a partial "
                        + "history as if it were complete."
                );

            return new EventStreamSlice(0, end, events);
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<StreamSegment>> ListSegmentsAsync(
        Guid actorId,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var manifest = ReadManifestCore(actorId);
            if (manifest is null || manifest.Segments.Count == 0)
                return Array.Empty<StreamSegment>();

            var result = new StreamSegment[manifest.Segments.Count];
            for (var i = 0; i < result.Length; i++)
            {
                var segment = manifest.Segments[i];
                result[i] = new StreamSegment(
                    actorId,
                    segment.Ordinal,
                    segment.FromVersion,
                    segment.ToVersion
                );
            }

            return result;
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<IEvent>?> ReadSegmentAsync(
        Guid actorId,
        int ordinal,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var manifest = ReadManifestCore(actorId);
            if (manifest is null)
                return null;

            SegmentManifestEntry? found = null;
            foreach (var segment in manifest.Segments)
            {
                if (segment.Ordinal == ordinal)
                {
                    found = segment;
                    break;
                }
            }

            if (found is null)
                return null;

            return await ReadSegmentCoreAsync(actorId, found, ct).ConfigureAwait(false);
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    // ═══════════════════════════════════════════════════════════
    // ICompactedEventStore — cut and retention
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public async ValueTask<CompactOutcome> TryCompactAsync(
        Guid actorId,
        ulong atVersion,
        CancellationToken ct = default
    )
    {
        // atVersion == 0 is the CALLER's argument error, checked before the gate and before any
        // observation (even a missing stream throws for it).
        if (atVersion == 0)
            throw new ArgumentOutOfRangeException(
                nameof(atVersion),
                atVersion,
                "atVersion is 1-based; 0 cannot be a cut point."
            );

        ct.ThrowIfCancellationRequested();

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            // Two attempts: one normal pass, or a self-heal pass that restarts from the healed state.
            for (var attempt = 0; attempt < 2; attempt++)
            {
                var path = ExistingPathFor(actorId);
                if (path is null)
                    return CompactOutcome.NotFound;

                StreamHeader header;
                HotLayout layout;
                await using (var stream = OpenRead(path))
                {
                    header = JsonlStreamHeader.ReadAtStart(stream);
                    layout = ScanHotLayout(stream, path, header);
                }

                var baseVersion = header.BaseVersion;
                var end = baseVersion + layout.Count;

                var manifest = ReadManifestCore(actorId);
                if (manifest is not null)
                {
                    if (manifest.BaseVersion > baseVersion)
                    {
                        // Crash window ③→④: the manifest was written, the hot stream was not rewritten
                        // yet. The header is the hot authority; verify and SELF-HEAL here, then retry
                        // from the healed state. A manifest past the stream's end cannot be healed.
                        if (manifest.BaseVersion > end)
                            throw new InvalidOperationException(
                                $"Aggregate '{actorId:D}': the segment manifest baseVersion "
                                    + $"{manifest.BaseVersion} is past the stream's end version {end}. "
                                    + "Refusing to guess; reconcile the manifest and the hot stream by hand."
                            );

                        await SelfHealHotAsync(actorId, path, header, layout, manifest, entry)
                            .ConfigureAwait(false);
                        continue;
                    }

                    if (manifest.BaseVersion < baseVersion)
                        throw new InvalidOperationException(
                            $"Aggregate '{actorId:D}': the segment manifest baseVersion "
                                + $"{manifest.BaseVersion} is behind the stream header baseVersion "
                                + $"{baseVersion}. Refusing to guess; reconcile the manifest and the hot "
                                + "stream by hand."
                        );
                }

                if (atVersion <= baseVersion)
                    return CompactOutcome.AlreadyCompacted;

                if (atVersion > end)
                    return CompactOutcome.VersionOutOfRange;

                // The snapshot is the precondition: a durable, decodable snapshot AT atVersion. The
                // lock-free read is deliberate — this method already holds the per-actor gate.
                var snapshot = LoadSnapshotCore(actorId);
                if (snapshot is null)
                    return CompactOutcome.NoSnapshot;
                if (snapshot.Version != atVersion)
                    return CompactOutcome.SnapshotMismatch;

                // The raw byte slice the cut moves: [header end, start of the first event AFTER
                // atVersion) — or the end of the last complete event when atVersion is the end. Trailing
                // blank lines before the next event travel with the archived prefix; a torn tail and
                // trailing blanks after the last event are dropped from both halves (never an event).
                long prefixStart = header.Length;
                long tailEnd = layout.EndOffset;
                long tailStart;
                if (atVersion < end)
                {
                    await using var stream = OpenRead(path);
                    _ = JsonlStreamHeader.ReadAtStart(stream);
                    var relativeNext = (atVersion + 1) - baseVersion;
                    tailStart = JsonlLines.Scan(stream, relativeNext, header.Length).Offset;
                }
                else
                {
                    tailStart = tailEnd;
                }

                var prefixEnd = tailStart;

                var ordinal = manifest is { Segments.Count: > 0 }
                    ? manifest.Segments[^1].Ordinal + 1
                    : 1;

                var streamKind =
                    manifest is { StreamKind.Length: > 0 } existingManifestKind
                        ? existingManifestKind.StreamKind
                    : header.Kind is { Length: > 0 } headerKind ? headerKind
                    : await FirstHotEventTypeNameAsync(path).ConfigureAwait(false);

                // ── Step 6: the immutable segment (adopt a matching orphan, otherwise write temp+rename) ──
                var segmentHeader = new SegmentHeader(actorId, ordinal, baseVersion, atVersion);
                var segmentPath = SegmentPathFor(actorId, ordinal);
                if (File.Exists(segmentPath))
                {
                    var actual = ReadSegmentHeaderFile(segmentPath);
                    if (actual != segmentHeader)
                        throw new InvalidOperationException(
                            $"Aggregate '{actorId:D}': the segment file '{segmentPath}' already exists "
                                + $"but its header ({actual}) does not match the requested cut "
                                + $"({segmentHeader}). Refusing to overwrite an immutable segment; "
                                + "reconcile the segment directory by hand."
                        );
                    // Matching header: an orphan left by a crash between the segment rename and the
                    // manifest update — adopt it (the immutable bytes are already in place).
                }
                else
                {
                    await using var source = OpenRead(path);
                    JsonlSegmentFile.WriteImmutable(
                        segmentPath,
                        segmentHeader,
                        source,
                        prefixStart,
                        prefixEnd
                    );
                }

                // ── Step 7: the manifest (atomic temp+fsync+rename) ──
                var entries = manifest is null
                    ? new List<SegmentManifestEntry>()
                    : [.. manifest.Segments];
                entries.Add(new SegmentManifestEntry(ordinal, baseVersion, atVersion));
                var newManifest = new JsonlSegmentManifest(actorId, atVersion, streamKind, entries);
                newManifest.Validate();
                WriteManifestCore(actorId, newManifest);

                // ── Step 8: the hot stream rewrite (base switch + truncation in ONE atomic rename) ──
                var newHeader = JsonlStreamHeader.Encode(atVersion, streamKind);
                RewriteHotStream(path, newHeader, tailStart, tailEnd);

                // ── Step 9: cleanup (best effort — never turns Compacted into a failure) ──
                try
                {
                    _tailOffsets.TryRemove(actorId, out _);
                }
                catch
                {
                    // dictionary removal cannot fail; defensive
                }

                TryDeleteMark(actorId);
                _markBuckets.TryRemove(actorId, out _);
                entry.Seed(end, newHeader.Length + (tailEnd - tailStart));

                try
                {
                    _logger?.Info(
                        $"Compacted aggregate '{actorId:D}': archived versions "
                            + $"({baseVersion}, {atVersion}] as segment {ordinal} "
                            + $"({atVersion - baseVersion} events), hot slice now holds versions "
                            + $"{atVersion + 1}..{end} ({end - atVersion} events)."
                    );
                }
                catch
                {
                    // a log sink's failure must not fail a durable cut.
                }

                return CompactOutcome.Compacted;
            }

            // Two passes both requested a self-heal: unreachable unless the manifest changed between
            // them external to this gate. Answer the honest accounting error.
            throw new InvalidOperationException(
                $"Aggregate '{actorId:D}': the stream could not be settled after a self-heal retry; "
                    + "reconcile the manifest and the hot stream by hand."
            );
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<bool> TryDeleteSegmentAsync(
        Guid actorId,
        int ordinal,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var manifest = ReadManifestCore(actorId);
            if (manifest is null || manifest.Segments.Count == 0)
                return false;

            // Retention is PREFIX-only: only the oldest retained segment (lowest ordinal, which the
            // manifest lists first) may be deleted, so the surviving list stays contiguous and
            // non-overlapping. A missing ordinal or any non-oldest ordinal is refused with false.
            if (manifest.Segments[0].Ordinal != ordinal)
                return false;

            var remaining = new List<SegmentManifestEntry>(manifest.Segments.Count - 1);
            for (var i = 1; i < manifest.Segments.Count; i++)
                remaining.Add(manifest.Segments[i]);

            var updated = manifest with { Segments = remaining };
            updated.Validate();

            // The manifest is authority: write it atomically FIRST, then remove the file. A failed
            // delete leaves an orphan file the manifest no longer lists (ignored, never trusted).
            WriteManifestCore(actorId, updated);

            var segmentPath = SegmentPathFor(actorId, ordinal);
            try
            {
                if (File.Exists(segmentPath))
                    File.Delete(segmentPath);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                _logger?.Warning(
                    $"Segment '{segmentPath}' was removed from the manifest of aggregate "
                        + $"'{actorId:D}' but its file could not be deleted: {ex.Message}. It is now "
                        + "an orphan and is never read again."
                );
            }

            return true;
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    // ═══════════════════════════════════════════════════════════
    // Compaction internals
    // ═══════════════════════════════════════════════════════════

    private readonly record struct HotLayout(ulong Count, long EndOffset);

    private string SegmentDirectoryFor(Guid actorId) =>
        Path.Combine(_segmentRoot, actorId.ToString("D"));

    private string SegmentPathFor(Guid actorId, int ordinal) =>
        Path.Combine(SegmentDirectoryFor(actorId), $"seg-{ordinal:D8}.jsonl");

    private string ManifestPathFor(Guid actorId) =>
        Path.Combine(SegmentDirectoryFor(actorId), "manifest.json");

    /// <summary>Read the manifest, or null when the actor has none. Malformed/continuity-broken throws.</summary>
    private JsonlSegmentManifest? ReadManifestCore(Guid actorId)
    {
        var path = ManifestPathFor(actorId);
        if (!File.Exists(path))
            return null;

        var bytes = File.ReadAllBytes(path);
        try
        {
            return JsonlSegmentManifest.Decode(bytes, actorId);
        }
        catch (InvalidOperationException ex)
        {
            throw new InvalidOperationException(
                $"Segment manifest '{path}' is unusable: {ex.Message}",
                ex
            );
        }
    }

    /// <summary>Write the manifest atomically: same-directory temp + flush-to-disk + rename over.</summary>
    private void WriteManifestCore(Guid actorId, JsonlSegmentManifest manifest)
    {
        manifest.Validate();
        var directory = SegmentDirectoryFor(actorId);
        Directory.CreateDirectory(directory);
        var path = ManifestPathFor(actorId);
        var bytes = JsonlSegmentManifest.Encode(manifest);

        var temp = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            using (
                var stream = new FileStream(
                    temp,
                    FileMode.CreateNew,
                    FileAccess.Write,
                    FileShare.None,
                    bufferSize: 16 * 1024,
                    FileOptions.WriteThrough
                )
            )
            {
                stream.Write(bytes);
                stream.Flush(flushToDisk: true);
            }

            File.Move(temp, path, overwrite: true);
        }
        catch
        {
            TryDeleteFile(temp);
            throw;
        }
    }

    /// <summary>Count the hot slice and record where its last complete event line ends.</summary>
    private HotLayout ScanHotLayout(Stream stream, string path, StreamHeader header)
    {
        var scanned = JsonlLines.Scan(stream, fromVersion: 1, header.Length);
        if (scanned.TornTail)
            ReportTornTail(path);
        return new HotLayout(scanned.Count, scanned.EndOffset);
    }

    /// <summary>Load the hot events from the stream's CURRENT position (after the header line).</summary>
    private async ValueTask<List<IEvent>> LoadHotEventsAsync(
        Stream stream,
        string path,
        CancellationToken ct
    )
    {
        var events = new List<IEvent>();
        var scanner = new JsonlLineScanner(stream);
        while (await scanner.MoveNextAsync(ct).ConfigureAwait(false))
        {
            if (!scanner.CurrentTerminated)
            {
                ReportTornTail(path);
                break;
            }

            var line = scanner.CurrentSpan;
            if (JsonlLines.IsBlank(line))
                continue;

            events.Add(DeserializeLine(line, path));
        }

        return events;
    }

    /// <summary>
    /// Read one segment listed by the manifest: verify the file's header against the manifest entry,
    /// deserialize every event line and verify the event count equals <c>ToVersion - FromVersion</c>.
    /// Any disagreement is an <see cref="InvalidOperationException"/> (the manifest is the authority the
    /// file must agree with).
    /// </summary>
    private async ValueTask<List<IEvent>> ReadSegmentCoreAsync(
        Guid actorId,
        SegmentManifestEntry expected,
        CancellationToken ct
    )
    {
        var path = SegmentPathFor(actorId, expected.Ordinal);
        if (!File.Exists(path))
            throw new InvalidOperationException(
                $"Aggregate '{actorId:D}': the segment manifest lists ordinal {expected.Ordinal} "
                    + $"(versions ({expected.FromVersion}, {expected.ToVersion}]) but '{path}' is "
                    + "missing. Retention may have removed a segment the manifest still lists; "
                    + "reconcile the segment directory by hand."
            );

        await using var stream = OpenRead(path);
        SegmentHeader header;
        try
        {
            header = JsonlSegmentFile.ReadHeader(stream, path);
        }
        catch (InvalidOperationException ex)
        {
            throw new InvalidOperationException(
                $"Segment '{path}' disagrees with the manifest: {ex.Message}",
                ex
            );
        }

        if (
            header.ActorId != actorId
            || header.Ordinal != expected.Ordinal
            || header.FromVersion != expected.FromVersion
            || header.ToVersion != expected.ToVersion
        )
        {
            throw new InvalidOperationException(
                $"Segment '{path}' header (actorId={header.ActorId:D}, ordinal={header.Ordinal}, "
                    + $"from={header.FromVersion}, to={header.ToVersion}) disagrees with the manifest "
                    + $"entry (actorId={actorId:D}, ordinal={expected.Ordinal}, "
                    + $"from={expected.FromVersion}, to={expected.ToVersion})."
            );
        }

        var events = new List<IEvent>(
            (int)Math.Min(expected.ToVersion - expected.FromVersion, 1024)
        );
        var scanner = new JsonlLineScanner(stream);
        while (await scanner.MoveNextAsync(ct).ConfigureAwait(false))
        {
            if (!scanner.CurrentTerminated)
            {
                ReportTornTail(path);
                break;
            }

            var line = scanner.CurrentSpan;
            if (JsonlLines.IsBlank(line))
                continue;

            events.Add(DeserializeLine(line, path));
        }

        var expectedCount = header.Count;
        if ((ulong)events.Count != expectedCount)
            throw new InvalidOperationException(
                $"Segment '{path}' holds {events.Count} deserializable events but its header records "
                    + $"{expectedCount} (versions ({expected.FromVersion}, {expected.ToVersion}])."
            );

        return events;
    }

    /// <summary>Read one segment file's header (for adoption of a crash-orphan).</summary>
    private SegmentHeader ReadSegmentHeaderFile(string path)
    {
        using var stream = OpenRead(path);
        return JsonlSegmentFile.ReadHeader(stream, path);
    }

    /// <summary>The first hot event's concrete type name — the stream kind of a first cut.</summary>
    private async ValueTask<string> FirstHotEventTypeNameAsync(string path)
    {
        await using var stream = OpenRead(path);
        JsonlStreamHeader.ReadAtStart(stream);
        var scanner = new JsonlLineScanner(stream);
        while (await scanner.MoveNextAsync(CancellationToken.None).ConfigureAwait(false))
        {
            if (!scanner.CurrentTerminated)
                break;
            var line = scanner.CurrentSpan;
            if (JsonlLines.IsBlank(line))
                continue;

            return DeserializeLine(line, path).GetType().Name;
        }

        throw new InvalidOperationException(
            $"The stream '{path}' has no first event to derive its stream kind from."
        );
    }

    /// <summary>
    /// Self-heal the crash window "manifest ahead of the hot header": rewrite the hot stream with the
    /// manifest's base version and kind plus the raw bytes of the events above that base. If the newest
    /// segment file is gone the hot stream still holds those events, so healing never depends on the
    /// segment file existing.
    /// </summary>
    private async ValueTask SelfHealHotAsync(
        Guid actorId,
        string path,
        StreamHeader header,
        HotLayout layout,
        JsonlSegmentManifest manifest,
        JsonlLockEntry entry
    )
    {
        var manifestBase = manifest.BaseVersion;
        var end = header.BaseVersion + layout.Count;

        long tailStart;
        if (manifestBase < end)
        {
            await using var stream = OpenRead(path);
            _ = JsonlStreamHeader.ReadAtStart(stream);
            var relativeNext = (manifestBase + 1) - header.BaseVersion;
            tailStart = JsonlLines.Scan(stream, relativeNext, header.Length).Offset;
        }
        else
        {
            tailStart = layout.EndOffset;
        }

        var newHeader = JsonlStreamHeader.Encode(manifestBase, manifest.StreamKind);
        RewriteHotStream(path, newHeader, tailStart, layout.EndOffset);

        _tailOffsets.TryRemove(actorId, out _);
        TryDeleteMark(actorId);
        _markBuckets.TryRemove(actorId, out _);
        entry.Seed(end, newHeader.Length + (layout.EndOffset - tailStart));

        try
        {
            _logger?.Warning(
                $"Healed aggregate '{actorId:D}' from a manifest-ahead crash window: the hot stream's "
                    + $"base version was {header.BaseVersion} while the manifest recorded "
                    + $"{manifestBase}; rewrote the hot stream at base {manifestBase} "
                    + $"({end - manifestBase} hot events)."
            );
        }
        catch
        {
            // a log sink's failure must not fail a healing rewrite.
        }
    }

    /// <summary>
    /// Replace the hot stream atomically with <paramref name="newHeader"/> followed by the raw bytes
    /// [<paramref name="tailStart"/>, <paramref name="tailEnd"/>) of the current file: same-directory
    /// temp + flush-to-disk + rename over (the base switch and the prefix removal are ONE operation).
    /// </summary>
    private void RewriteHotStream(string path, byte[] newHeader, long tailStart, long tailEnd)
    {
        var temp = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            using (var source = OpenRead(path))
            using (
                var destination = new FileStream(
                    temp,
                    FileMode.CreateNew,
                    FileAccess.Write,
                    FileShare.None,
                    bufferSize: 64 * 1024,
                    FileOptions.WriteThrough
                )
            )
            {
                destination.Write(newHeader);
                CopyRawByteRange(source, tailStart, tailEnd, destination);
                destination.Flush(flushToDisk: true);
            }

            File.Move(temp, path, overwrite: true);
        }
        catch
        {
            TryDeleteFile(temp);
            throw;
        }
    }

    private static void CopyRawByteRange(
        FileStream source,
        long fromOffset,
        long toOffset,
        FileStream destination
    )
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
                    throw new IOException("The hot stream ended before the raw slice did.");
                destination.Write(buffer, 0, read);
                remaining -= read;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static void TryDeleteFile(string path)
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

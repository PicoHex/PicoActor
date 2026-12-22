namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// THE CHEAP TAIL / RANGE READ (IEventLogTailReader).
/// <para>
/// Opening a cursor at version V numbers the stream from its START, so reaching the tail of a 48 MB
/// stream costs a pass over the bytes before it. These members answer "the last N events" and "events
/// V1..V2" walking the file from its END: a bounded byte walk finds the last N lines, and the stream
/// length comes from a verified tail mark (version + byte length + a witness of the prefix it covers) —
/// or from the usual byte scan when no mark can be believed, never from a wrong count.
/// </para>
/// </summary>
public sealed class JsonlTailReaderTests
{
    private static string StreamPath(string root, Guid id) =>
        Path.Combine(root, id.ToString("D") + ".jsonl");

    private static IReadOnlyList<IEvent> Range(int from, int count) =>
        Enumerable.Range(from, count).Select(i => (IEvent)new SSnapshotAdded(i)).ToList();

    private static int ValueAt(IReadOnlyList<IEvent> events, int index) =>
        ((SSnapshotAdded)events[index]).Delta;

    // ═══════════════════════════════════════════════════════════════
    // ReadTailAsync
    // ═══════════════════════════════════════════════════════════════

    [Test, Timeout(15000)]
    public async Task Tail_ReadsTheLastEvents_AndReportsTheStreamLength_AndParsesOnlyTheTail(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, Range(1, 10));

        var before = store.DeserializedEventCount;
        var tail = await store.ReadTailAsync(id, 3);

        await Assert.That(tail).IsNotNull();
        await Assert.That(tail!.End).IsEqualTo(10UL);
        await Assert.That(tail.Events.Count).IsEqualTo(3);
        await Assert.That(ValueAt(tail.Events, 0)).IsEqualTo(8);
        await Assert.That(ValueAt(tail.Events, 1)).IsEqualTo(9);
        await Assert.That(ValueAt(tail.Events, 2)).IsEqualTo(10);

        // THE POINT: the read deserialized ONLY the tail — not the whole stream.
        await Assert.That(store.DeserializedEventCount - before).IsEqualTo(3L);
    }

    [Test, Timeout(15000)]
    public async Task Tail_LargerThanTheStream_AnswersTheWholeStream(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, Range(1, 4));

        var tail = await store.ReadTailAsync(id, 100);

        await Assert.That(tail!.End).IsEqualTo(4UL);
        await Assert.That(tail.Events.Count).IsEqualTo(4);
        await Assert.That(ValueAt(tail.Events, 0)).IsEqualTo(1);
        await Assert.That(ValueAt(tail.Events, 3)).IsEqualTo(4);
    }

    [Test, Timeout(15000)]
    public async Task Tail_OfAMissingStream_IsNull_AndBadArgumentsThrow(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);

        await Assert.That(await store.ReadTailAsync(Guid.NewGuid(), 3)).IsNull();
        await Assert.That(await store.ReadRangeAsync(Guid.NewGuid(), 1, 3)).IsNull();

        Exception? badMax = null;
        try
        {
            await store.ReadTailAsync(Guid.NewGuid(), 0);
        }
        catch (Exception ex)
        {
            badMax = ex;
        }

        await Assert.That(badMax is ArgumentOutOfRangeException).IsTrue();

        Exception? zeroVersion = null;
        try
        {
            await store.ReadRangeAsync(Guid.NewGuid(), 0, 3);
        }
        catch (Exception ex)
        {
            zeroVersion = ex;
        }

        await Assert.That(zeroVersion is ArgumentOutOfRangeException).IsTrue();
    }

    [Test, Timeout(15000)]
    public async Task Tail_AcrossTheMarkStride_StillAnswersExactly(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();

        // Cross the mark stride (128) several times, in batches of different sizes.
        await store.AppendAsync(id, 0, Range(1, 100));
        await store.AppendAsync(id, 100, Range(101, 100));
        await store.AppendAsync(id, 200, Range(201, 100));

        // A tail mark was left behind and is what the read is using ("End == 300" from it + the lines
        // after it), and only the 5 asked-for events are deserialized.
        var markPath = Path.Combine(temp.Root + "-marks", id.ToString("D") + ".mark");
        await Assert.That(File.Exists(markPath)).IsTrue();

        var before = store.DeserializedEventCount;
        var tail = await store.ReadTailAsync(id, 5);
        await Assert.That(tail!.End).IsEqualTo(300UL);
        await Assert.That(tail.Events.Count).IsEqualTo(5);
        await Assert.That(ValueAt(tail.Events, 0)).IsEqualTo(296);
        await Assert.That(ValueAt(tail.Events, 4)).IsEqualTo(300);
        await Assert.That(store.DeserializedEventCount - before).IsEqualTo(5L);

        // ... and the END of the stream is still reachable exactly when the count crosses the stride.
        await Assert.That(await store.GetVersionAsync(id)).IsEqualTo(300UL);
    }

    [Test, Timeout(15000)]
    public async Task Tail_WithNoOrCorruptMark_StillAnswersCorrectly(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, Range(1, 10));

        var markPath = Path.Combine(temp.Root + "-marks", id.ToString("D") + ".mark");
        await Assert.That(File.Exists(markPath)).IsTrue();

        // A mark that does not hash to the file it names: not believed (it falls back to counting lines).
        var bytes = await File.ReadAllBytesAsync(markPath, cancellationToken);
        bytes[20] ^= 0xFF; // break the witness
        await File.WriteAllBytesAsync(markPath, bytes, cancellationToken);

        var tail = await store.ReadTailAsync(id, 3);
        await Assert.That(tail!.End).IsEqualTo(10UL);
        await Assert.That(tail.Events.Count).IsEqualTo(3);
        await Assert.That(ValueAt(tail.Events, 2)).IsEqualTo(10);

        // No mark at all: same answer.
        File.Delete(markPath);
        var afterDeletion = await store.ReadTailAsync(id, 3);
        await Assert.That(afterDeletion!.End).IsEqualTo(10UL);
        await Assert.That(ValueAt(afterDeletion.Events, 2)).IsEqualTo(10);
    }

    [Test, Timeout(15000)]
    public async Task Tail_IgnoresTheTornTailAndBlankLines(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, Range(1, 5));

        var path = StreamPath(temp.Root, id);
        await File.AppendAllTextAsync(
            path,
            "   \n" + "{\"$type\":\"half-a-line\"",
            cancellationToken
        );

        // The blank line and the unterminated fragment are NOT events: the count stays 5 and the tail is
        // the 5 real events.
        var tail = await store.ReadTailAsync(id, 2);
        await Assert.That(tail!.End).IsEqualTo(5UL);
        await Assert.That(tail.Events.Count).IsEqualTo(2);
        await Assert.That(ValueAt(tail.Events, 0)).IsEqualTo(4);
        await Assert.That(ValueAt(tail.Events, 1)).IsEqualTo(5);
    }

    // ═══════════════════════════════════════════════════════════════
    // ReadRangeAsync
    // ═══════════════════════════════════════════════════════════════

    [Test, Timeout(15000)]
    public async Task Range_ReadsTheRequestedVersions_AndClipsAtTheEnd(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, Range(1, 10));

        var before = store.DeserializedEventCount;
        var range = await store.ReadRangeAsync(id, 3, 5);
        await Assert.That(range).IsNotNull();
        await Assert.That(range!.End).IsEqualTo(10UL);
        await Assert.That(range.Events.Count).IsEqualTo(3);
        await Assert.That(ValueAt(range.Events, 0)).IsEqualTo(3);
        await Assert.That(ValueAt(range.Events, 2)).IsEqualTo(5);
        await Assert.That(store.DeserializedEventCount - before).IsEqualTo(3L);

        // Past the end: clipped to the stream's length.
        var clipped = await store.ReadRangeAsync(id, 8, 100);
        await Assert.That(clipped!.End).IsEqualTo(10UL);
        await Assert.That(clipped.Events.Count).IsEqualTo(3);
        await Assert.That(ValueAt(clipped.Events, 2)).IsEqualTo(10);

        // Starting past the end, or an inverted range: an empty answer, not an error.
        var past = await store.ReadRangeAsync(id, 11, 100);
        await Assert.That(past!.Events.Count).IsEqualTo(0);
        await Assert.That(past.End).IsEqualTo(10UL);
        var inverted = await store.ReadRangeAsync(id, 5, 3);
        await Assert.That(inverted!.Events.Count).IsEqualTo(0);
    }

    [Test, Timeout(15000)]
    public async Task Range_NearTheEnd_IsAlsoDeserialisedOnlyWhereAsked(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, Range(1, 400));

        // A range near the END uses the backward walk: only the range's own events are parsed.
        var before = store.DeserializedEventCount;
        var range = await store.ReadRangeAsync(id, 396, 400);
        await Assert.That(range!.End).IsEqualTo(400UL);
        await Assert.That(range.Events.Count).IsEqualTo(5);
        await Assert.That(ValueAt(range.Events, 0)).IsEqualTo(396);
        await Assert.That(ValueAt(range.Events, 4)).IsEqualTo(400);
        await Assert.That(store.DeserializedEventCount - before).IsEqualTo(5L);
    }
}

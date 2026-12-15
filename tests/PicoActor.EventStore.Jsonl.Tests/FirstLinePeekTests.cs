using PicoLog.Abs;

namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// The FIRST-LINE PEEK, at the size the store now reads it.
/// <para>
/// A first-line peek used to run through a 64 KiB read buffer for every stream (audit C1/C5); it now
/// reads through one sized for the question (a few hundred bytes) and answers from a VIEW of that buffer
/// instead of a copy. Every case below is a shape where a smaller read could silently change the ANSWER
/// rather than the byte count — a line longer than the buffer, a run of blank lines, the torn tail — plus
/// the one shortcut the enumeration takes and the guard without which it may not take it.
/// </para>
/// <para>
/// These are not performance tests: they are the functional fence around the read-granularity change, and
/// they run on every build. Each one was verified by breaking the code it guards and watching it go red —
/// the break and its failure message are recorded in <c>docs/perf/lane-jsonl.md</c> §5.
/// </para>
/// </summary>
public sealed class FirstLinePeekTests
{
    /// <summary>
    /// P1 — the peek must keep READING until the line terminator, not until its buffer ends. The line
    /// here is 2 034 bytes, four times the 512-byte peek buffer, so the answer cannot come from the first
    /// read. The padding is JSON-insignificant whitespace between members, not a second format: the line
    /// deserializes to the same event either way.
    /// </summary>
    [Test, Timeout(15000)]
    public async Task P1_FirstLineLongerThanThePeekBuffer_IsStillTheFirstEvent(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();

        var padded = "{\"$type\":\"ss-added\"" + new string(' ', 2_000) + ",\"Delta\" :   1}";
        await File.WriteAllTextAsync(StreamPath(temp.Root, id), padded + "\n", cancellationToken);

        await Assert
            .That(await store.PeekFirstAsync(id) as SSnapshotAdded)
            .IsEqualTo(new SSnapshotAdded(1));

        // The same answer through the enumeration, which is the second caller of the same peek.
        await Assert.That(await store.ListAggregateIdsAsync(nameof(SSnapshotAdded))).Contains(id);
    }

    /// <summary>
    /// P2 — a blank line is skipped, not answered, so "there is no first event" may only be said at the
    /// END of the file. 700 of them is more than one peek buffer: that is exactly the shape a peek that
    /// stopped at its first read would get wrong, reporting "no first event" for a stream whose event is
    /// 700 bytes further in.
    /// </summary>
    [Test, Timeout(15000)]
    public async Task P2_BlankLinesBeforeTheFirstEvent_CrossMoreThanOneRead(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();

        var text = new string('\n', 700) + "{\"$type\":\"ss-added\",\"Delta\":2}\n";
        await File.WriteAllTextAsync(StreamPath(temp.Root, id), text, cancellationToken);

        await Assert
            .That(await store.PeekFirstAsync(id) as SSnapshotAdded)
            .IsEqualTo(new SSnapshotAdded(2));
        await Assert.That(await store.ListAggregateIdsAsync(nameof(SSnapshotAdded))).Contains(id);
    }

    /// <summary>
    /// P3 — a file whose ONLY line has no terminator is the torn tail a crash leaves: not an event, so
    /// the peek answers null and the enumeration omits the id. A zero-length file (the leftover a failed
    /// append leaves behind) is not even OPENED, which is what keeps the length check ahead of the read.
    /// </summary>
    [Test, Timeout(15000)]
    public async Task P3_UnterminatedFirstLine_YieldsNoFirstEvent(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var torn = Guid.NewGuid();
        var empty = Guid.NewGuid();

        await File.WriteAllTextAsync(
            StreamPath(temp.Root, torn),
            "{\"$type\":\"ss-added\",\"Delta\":3}",
            cancellationToken
        );
        await File.WriteAllBytesAsync(StreamPath(temp.Root, empty), [], cancellationToken);

        await Assert.That(await store.PeekFirstAsync(torn)).IsNull();

        var openedBefore = store.FilesOpened;
        await Assert.That(await store.ListAggregateIdsAsync(nameof(SSnapshotAdded))).IsEmpty();

        // ONE open: the torn stream's. The zero-length one is not a stream and is never opened.
        await Assert.That(store.FilesOpened - openedBefore).IsEqualTo(1L);
    }

    /// <summary>
    /// P4 — the other torn-tail shape: a GOOD first line, terminated, followed by the half-written line a
    /// crash left. The first event is an event (only the tail is torn), so both the peek and the
    /// enumeration answer with it.
    /// </summary>
    [Test, Timeout(15000)]
    public async Task P4_TornTailAfterAGoodFirstLine_StillYieldsTheFirstEvent(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = new JsonlEventStore<ConformanceEvent>(temp.Root);
        var id = Guid.NewGuid();

        await File.WriteAllTextAsync(
            StreamPath(temp.Root, id),
            "{\"$type\":\"ss-added\",\"Delta\":4}\n{\"$type\":\"ss-ad",
            cancellationToken
        );

        await Assert
            .That(await store.PeekFirstAsync(id) as SSnapshotAdded)
            .IsEqualTo(new SSnapshotAdded(4));
        await Assert.That(await store.ListAggregateIdsAsync(nameof(SSnapshotAdded))).Contains(id);
    }

    /// <summary>
    /// P5 — under <see cref="FileNameFormat.IdOnly"/> the enumeration reads a stream's first line through
    /// the DIRECTORY ENTRY it already classified instead of re-deriving the path from the id. The name
    /// grammar accepts a GUID in any hex case, so a file spelled in upper case classifies as this id's
    /// stream while every other read of that id spells it in lower case — two different names on a
    /// case-SENSITIVE file system.
    /// <para>
    /// The shortcut may therefore only be taken for the canonical spelling. The observable is the path a
    /// warning names (the peek's own message, spelled exactly as the store's other reads spell it) plus,
    /// on the case-sensitive side, the absence of an answer the store's own path could not reach. Both
    /// branches are the behaviour from BEFORE the change, deliberately.
    /// </para>
    /// </summary>
    [Test, Timeout(15000)]
    public async Task P5_Enumeration_TakesTheShortcutOnlyForTheCanonicalName(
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
        var id = Guid.NewGuid();
        var canonical = Path.Combine(temp.Root, id.ToString("D") + ".jsonl");
        var upper = Path.Combine(temp.Root, id.ToString("D").ToUpperInvariant() + ".jsonl");

        // A stream whose name is a hex-case variant, with a first line that is not an event — so the peek
        // must both READ it (on a case-insensitive file system) and REPORT on it.
        await File.WriteAllTextAsync(upper, "~~~~ not an event ~~~\n", cancellationToken);

        await Assert.That(await store.ListAggregateIdsAsync(nameof(SSnapshotAdded))).IsEmpty();

        var messages = string.Join("\n", logger.Messages);
        // The discriminator is the FILE SYSTEM, not the OS name: macOS's default volume (APFS) is
        // case-insensitive exactly like Windows, so branching on IsWindows() sent a mac runner down
        // the case-sensitive arm and failed it — the store behaved correctly on all three.
        if (CaseInsensitiveVolume(temp.Root))
        {
            // The canonical name resolves to the same file, so the id IS read — and the path the store
            // reports is the CANONICAL one, not the spelling the directory happened to carry.
            await Assert.That(messages.Contains(canonical, StringComparison.Ordinal)).IsTrue();
            await Assert.That(messages.Contains(upper, StringComparison.Ordinal)).IsFalse();
        }
        else
        {
            // Case-sensitive: the canonical path does not exist, so this stream is not this id at all —
            // the store must neither read it nor report on it. Asserting `messages` is EMPTY is wrong:
            // the constructor logs the event-type bindings, so it is never empty on any platform. The
            // claim is about THIS stream: neither spelling of its path may appear.
            await Assert.That(messages.Contains(canonical, StringComparison.Ordinal)).IsFalse();
            await Assert.That(messages.Contains(upper, StringComparison.Ordinal)).IsFalse();
        }
    }

    /// <summary>
    /// Whether <paramref name="root"/> sits on a case-insensitive volume — asked, not assumed.
    /// <c>OperatingSystem.IsWindows()</c> answers a different question: Windows is case-insensitive
    /// and Linux is not, but macOS is case-insensitive by default, so the platform name cannot decide.
    /// </summary>
    private static bool CaseInsensitiveVolume(string root)
    {
        var name = "CaseProbe-" + Guid.NewGuid().ToString("N") + ".tmp";
        var probe = Path.Combine(root, name);
        File.WriteAllText(probe, "");
        try
        {
            return File.Exists(Path.Combine(root, name.ToUpperInvariant()));
        }
        finally
        {
            File.Delete(probe);
        }
    }

    private static string StreamPath(string root, Guid id) =>
        Path.Combine(root, id.ToString("D") + ".jsonl");
}

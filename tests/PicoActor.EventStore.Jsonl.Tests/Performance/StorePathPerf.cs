namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// Where an append, an enumeration and a rebuild actually spend their time — the audit's tape measure.
/// <para>
/// The question is not "is this microsecond count small", it is "is any path here two orders of magnitude
/// more expensive than its OWN complexity demands". So every measurement below is paired with the size it
/// scales in (<c>N</c> = lines already in the stream, or streams already in the directory) and with a
/// control arm that does the minimum the operating system demands for the same work: a raw
/// <see cref="FileStream"/> append, a bare <see cref="File.Exists"/>, a bare
/// <see cref="Directory.CreateDirectory"/>. A store number without its floor is a number nobody can act on.
/// </para>
/// <para>
/// These are BENCHMARKS, not gates, so every test is <see cref="ExplicitAttribute"/>: they are slow, they
/// write megabytes of scratch files, and a build that fails because the box was busy is a build an operator
/// learns to ignore. Nothing is asserted about a duration; the COUNTS are asserted where a wrong count would
/// make the duration meaningless. Run one at a time, on an idle machine:
/// </para>
/// <code>
/// dotnet run --project tests/PicoActor.EventStore.Jsonl.Tests/PicoActor.EventStore.Jsonl.Tests.csproj -c Release -p:PublishAot=false -- --treenode-filter "/*/*/StorePathPerf/*" --output Detailed
/// </code>
/// <para>
/// AOT is a SEPARATE process and is never merged into these figures: publish the same assembly
/// (<c>dotnet publish tests/PicoActor.EventStore.Jsonl.Tests -c Release -r win-x64</c>) and run the native
/// executable with the same filter.
/// </para>
/// </summary>
// Serial on purpose: every arm here measures FILE SYSTEM work, and two arms in flight at once measure the
// scheduler plus each other. One process per test method is the strict form; this attribute is what keeps a
// whole-class run honest even when nobody remembers the filter.
[NotInParallel]
public sealed class StorePathPerf
{
    private const int Warmups = 1;
    private const int Samples = 5;

    /// <summary>Appends per timing sample: enough to swamp the clock, few enough that the file stays small.</summary>
    private const int AppendIterations = 200;

    /// <summary>Stream sizes for the read scaling: a busy stream and a production-sized one.</summary>
    private static readonly int[] StreamScales = [10, 1_000, 100_000];

    /// <summary>Directory sizes for the per-new-id and enumeration scaling.</summary>
    private static readonly int[] DirectoryScales = [100, 400, 1_200];

    private const int SeedBase = 10_000;

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // 1. AppendAsync: is the steady state O(1), and what does a COLD first append cost?
    // ════════════════════════════════════════════════════════════════════════════════════════════

    /// <summary>
    /// The tail-only claim, tested instead of believed: the same 1-event append against a stream that
    /// already holds 10 / 1 000 / 100 000 lines. A flat row is the O(1) steady state; a row that climbs
    /// with the size is a per-append rescan, i.e. where a hundred-fold hides.
    /// <para>
    /// The COLD row is the other half: a fresh store instance over the same directory, whose first append
    /// has no cached count and must learn it from the file. That pass is O(lines) by contract, so what is
    /// measured is its constant, not its shape.
    /// </para>
    /// </summary>
    [Test, Explicit, Category("Performance"), Timeout(1_800_000)]
    public async Task Append_SteadyStateVsColdStart(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;
        Console.WriteLine("══ AppendAsync — steady state (warm) vs cold first append (IdOnly) ══");

        foreach (var lines in StreamScales)
        {
            using var root = new TempRoot();
            var id = DeterministicId(1);
            var store = new JsonlEventStore<ConformanceEvent>(root.Root);

            // ONE batch: the seed's own cost is the encode of `lines` events, not `lines` appends.
            var version = await store.AppendAsync(id, 0, Seed(lines));

            var warm = await MeasureAsync(
                async () => version = await store.AppendAsync(id, version, [new SSnapshotAdded(9)]),
                AppendIterations
            );
            Report($"append 1 event → stream of {lines:N0} lines (warm cache)", warm);

            // Cold: a NEW instance pays the seed scan on its first append, because the cache it reads
            // describes a file no instance in this process has counted yet.
            var cold = await MeasureAsync(
                async () =>
                {
                    var instance = new JsonlEventStore<ConformanceEvent>(root.Root);
                    version = await instance.AppendAsync(id, version, [new SSnapshotAdded(8)]);
                },
                3
            );
            Report($"  first append after a cold start, same {lines:N0}-line stream", cold);

            // The scan alone, with no deserialization: GetVersion counts the stream and nothing else.
            var scan = await MeasureAsync(async () => _ = await store.GetVersionAsync(id), 20);
            Report("  GetVersionAsync over that stream (count pass, no parse)", scan);

            var load = await MeasureAsync(async () => _ = await store.LoadAsync(id), 3);
            Console.WriteLine(
                $"  LoadAsync over that stream: {Milliseconds(load.MedianUs)} "
                    + $"({load.MedianUs / Math.Max(1, lines):F2} µs/event)"
            );
            Console.WriteLine();
        }
    }

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // 2. A NEW id under TypePrefix: what does resolving a prefix cost per append?
    // ════════════════════════════════════════════════════════════════════════════════════════════

    /// <summary>
    /// The append path resolves its stream's path BEFORE it writes, and under
    /// <see cref="FileNameFormat.TypePrefix"/> a brand-new id has no entry in the <c>id → type</c> map, so
    /// <c>AppendingPathFor</c> falls into <c>ResolveTypeMiss</c>, which re-reads the WHOLE directory. The
    /// control arm is the same workload under <see cref="FileNameFormat.IdOnly"/>, where the name IS the id
    /// and no directory pass is needed at all.
    /// <para>
    /// Both arms create the SAME number of streams in a directory that grows from <c>N</c> to
    /// <c>N + 50</c>, so the only difference between them is which layout resolves the name. The arms are
    /// run SMALLEST-FIRST and then interleaved (IdOnly, TypePrefix) per size, so neither layout owns the
    /// process's first-touch page-cache warm-up.
    /// </para>
    /// </summary>
    [Test, Explicit, Category("Performance"), Timeout(1_800_000)]
    public async Task Append_NewIdResolutionPerLayout(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;
        const int NewIds = 50;

        Console.WriteLine(
            "══ AppendAsync of a brand-NEW id — a directory pass per new id (TypePrefix) vs nothing "
                + $"(IdOnly); {NewIds} new ids per sample ══"
        );

        foreach (var streams in DirectoryScales)
        {
            foreach (
                var format in (FileNameFormat[])[FileNameFormat.IdOnly, FileNameFormat.TypePrefix]
            )
            {
                using var root = new TempRoot();
                await SeedStreamsAsync(root.Root, streams, format);
                var store = new JsonlEventStore<ConformanceEvent>(
                    root.Root,
                    new JsonlEventStoreOptions { FileNameFormat = format }
                );
                var scansBefore = store.DirectoryScans;

                // Every call appends ids it has NEVER written: a re-used id would answer
                // ConcurrencyException instead of measuring a new-id resolve, so the counter that
                // makes the id unique also lives across samples.
                var created = 0;
                var measured = await MeasureAsync(
                    async () =>
                    {
                        for (var i = 0; i < NewIds; i++)
                            await store.AppendAsync(
                                DeterministicId(900_000 + streams * 1_000 + created++),
                                0,
                                [new SSnapshotAdded(i)]
                            );
                    },
                    // One sample already contains NewIds appends: 5 samples is 250 new streams.
                    3
                );

                var scans = store.DirectoryScans - scansBefore;
                Report(
                    $"{format, -10} root of {streams, 5:N0} streams → append a new id",
                    new Measurement(
                        measured.MedianUs / NewIds,
                        measured.MinUs / NewIds,
                        measured.MaxUs / NewIds,
                        measured.BytesPerOp / NewIds
                    )
                );
                Console.WriteLine(
                    $"  ... and the directory was re-read {scans} time(s) while "
                        + $"{NewIds * (1 + Samples)} new ids were appended"
                );
            }

            Console.WriteLine();
        }
    }

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // 3. Enumeration and the per-stream peek: IdOnly opens every stream to learn its type.
    // ════════════════════════════════════════════════════════════════════════════════════════════

    /// <summary>
    /// <c>ListAggregateIdsAsync</c> under <see cref="FileNameFormat.IdOnly"/> cannot read the type off the
    /// name, so it peeks the first EVENT of every stream — and a peek allocates a 64 KiB read buffer to
    /// return one line. Paired with the <see cref="FileNameFormat.TypePrefix"/> arm (names only, zero
    /// opens) and with <c>PeekFirstAsync</c> measured alone, on the same corpus. Both arms precede their
    /// measurement with a full collection and <see cref="Warmups"/> untimed run, so both are hot.
    /// </summary>
    [Test, Explicit, Category("Performance"), Timeout(1_800_000)]
    public async Task Enumerate_PerStreamPeek(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;

        foreach (var streams in (int[])[100, 1_000, 4_600])
        {
            Console.WriteLine(
                $"══ Listing the aggregate ids of {streams:N0} streams; one first-event peek = a 64 KiB read ══"
            );

            using var idOnlyRoot = new TempRoot();
            await SeedStreamsAsync(idOnlyRoot.Root, streams, FileNameFormat.IdOnly);
            var idOnly = new JsonlEventStore<ConformanceEvent>(idOnlyRoot.Root);
            var openedBefore = idOnly.FilesOpened;

            var idOnlyList = await MeasureAsync(
                async () => _ = await idOnly.ListAggregateIdsAsync(nameof(SSnapshotAdded)),
                3
            );
            Console.WriteLine(
                $"IdOnly     ListAggregateIdsAsync: {Milliseconds(idOnlyList.MedianUs)} "
                    + $"({idOnlyList.MedianUs * 1000 / streams:F1} ns/stream, "
                    + $"{idOnlyList.BytesPerOp / streams:N0} B/stream, "
                    + $"{idOnly.FilesOpened - openedBefore} open(s) over "
                    + $"{1 + Samples} samples)"
            );

            using var prefixedRoot = new TempRoot();
            await SeedStreamsAsync(prefixedRoot.Root, streams, FileNameFormat.TypePrefix);
            var prefixed = new JsonlEventStore<ConformanceEvent>(
                prefixedRoot.Root,
                new JsonlEventStoreOptions { FileNameFormat = FileNameFormat.TypePrefix }
            );

            var prefixedList = await MeasureAsync(
                async () => _ = await prefixed.ListAggregateIdsAsync(nameof(SSnapshotAdded)),
                3
            );
            Console.WriteLine(
                $"TypePrefix ListAggregateIdsAsync: {Milliseconds(prefixedList.MedianUs)} "
                    + $"({prefixedList.MedianUs * 1000 / streams:F1} ns/stream, "
                    + $"{prefixedList.BytesPerOp / streams:N0} B/stream, "
                    + $"{prefixed.FilesOpened} open(s))"
            );

            // The peek on its own, over the same streams: this is the unit the IdOnly enumeration and
            // ActorSystem.FindAggregateIds both pay per aggregate.
            var peek = await MeasureAsync(
                async () =>
                {
                    foreach (var id in FirstIds(streams))
                        _ = await idOnly.PeekFirstAsync(id);
                },
                1
            );
            Console.WriteLine(
                $"PeekFirstAsync x{streams:N0} (one stream each): {Milliseconds(peek.MedianUs)} "
                    + $"({peek.MedianUs * 1000 / streams:F1} ns/stream, "
                    + $"{peek.BytesPerOp / streams:N0} B/stream)"
            );
            Console.WriteLine();
        }
    }

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // 4. Read paths: a cursor drain (what a rebuild does), the count pass, a peek.
    // ════════════════════════════════════════════════════════════════════════════════════════════

    /// <summary>
    /// A rebuild reads the events with a CURSOR (<c>OpenAsync</c> + drain), so that is what is measured —
    /// against the count pass alone (<c>GetVersionAsync</c>, no parse) and against a single-line peek.
    /// </summary>
    [Test, Explicit, Category("Performance"), Timeout(1_800_000)]
    public async Task Read_CursorVersusCountVersusPeek(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        Console.WriteLine("══ Read paths per stream size (IdOnly) ══");

        foreach (var lines in (int[])[1_000, 100_000])
        {
            using var root = new TempRoot();
            var id = DeterministicId(2);
            var store = new JsonlEventStore<ConformanceEvent>(root.Root);
            await store.AppendAsync(id, 0, Seed(lines));

            var count = await MeasureAsync(async () => _ = await store.GetVersionAsync(id), 20);
            Console.WriteLine(
                $"GetVersionAsync (count {lines:N0} lines): {Milliseconds(count.MedianUs)} "
                    + $"({count.MedianUs * 1000 / lines:F2} ns/line)"
            );

            var drain = await MeasureAsync(
                async () =>
                {
                    await using var cursor = await store.OpenAsync(id, 1);
                    var seen = 0;
                    while (await cursor.MoveNextAsync())
                        seen++;

                    Expect(seen, lines, "cursor drain");
                },
                3
            );
            Console.WriteLine(
                $"OpenAsync + drain  ({lines:N0} events): {Milliseconds(drain.MedianUs)} "
                    + $"({drain.MedianUs * 1000 / lines:F2} ns/event, "
                    + $"{drain.BytesPerOp / lines:N0} B/event)"
            );

            var peek = await MeasureAsync(async () => _ = await store.PeekFirstAsync(id), 20);
            Console.WriteLine(
                $"PeekFirstAsync      (first line of {lines:N0}): "
                    + $"{Milliseconds(peek.MedianUs)} ({peek.BytesPerOp:N0} B/op)"
            );

            var snapshot = await MeasureAsync(
                async () => _ = await store.LoadSnapshotAsync(id),
                20
            );
            Console.WriteLine(
                $"LoadSnapshotAsync    (no snapshot exists): {Milliseconds(snapshot.MedianUs)}"
            );
            Console.WriteLine();
        }
    }

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // 5. Serialization: what one event costs to write, alone and inside a batch.
    // ════════════════════════════════════════════════════════════════════════════════════════════

    /// <summary>
    /// The store writes each event through <c>JsonSerializer.SerializeToUtf8Bytes</c> into a
    /// <see cref="MemoryStream"/> and then copies that buffer out with <c>ToArray()</c>. Measured here as
    /// the serializer alone (the floor), and as the store's own encode, which is the difference between a
    /// batch append of 1 and of 1 000 events on the same stream.
    /// </summary>
    [Test, Explicit, Category("Performance"), Timeout(600_000)]
    public async Task Serialization_PerEventCost(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;
        Console.WriteLine("══ Serialization cost per event ══");

        var event1 = new SSnapshotAdded(123456);
        var serializer = await MeasureAsync(
            () =>
            {
                _ = PicoJetson.JsonSerializer.SerializeToUtf8Bytes(event1);
                return Task.CompletedTask;
            },
            10_000
        );
        Console.WriteLine(
            $"JsonSerializer.SerializeToUtf8Bytes (1 event): {serializer.MedianUs * 1000:F1} ns/op, "
                + $"{serializer.BytesPerOp} B/op"
        );

        using var root = new TempRoot();
        var id = DeterministicId(3);
        var store = new JsonlEventStore<ConformanceEvent>(root.Root);

        var version = await store.AppendAsync(id, 0, [new SSnapshotAdded(0)]);
        var one = await MeasureAsync(
            async () => version = await store.AppendAsync(id, version, [new SSnapshotAdded(1)]),
            100
        );
        var thousand = await MeasureAsync(
            async () => version = await store.AppendAsync(id, version, Seed(1_000)),
            20
        );
        var perEvent = (thousand.MedianUs - one.MedianUs) / 999.0;
        Console.WriteLine(
            $"AppendAsync batch of 1:      {one.MedianUs:F1} µs/append ({one.BytesPerOp:N0} B/op)"
        );
        Console.WriteLine(
            $"AppendAsync batch of 1 000:  {thousand.MedianUs:F1} µs/append "
                + $"({thousand.BytesPerOp:N0} B/op)"
        );
        Console.WriteLine(
            $"  ⇒ per-event encode+write:   {perEvent:F2} µs/event "
                + $"({(thousand.BytesPerOp - one.BytesPerOp) / 999.0:N0} B/event — INCLUDES the "
                + "serializer above, the MemoryStream growth and its ToArray copy)"
        );
        Console.WriteLine();
    }

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // 6. Fixed cost attribution: which syscalls does one append buy, and what does fsync cost?
    // ════════════════════════════════════════════════════════════════════════════════════════════

    /// <summary>
    /// An append's floor is a set of file-system operations, not a JSON encode. Each one is timed alone
    /// here, next to the store's own steady-state append and next to a RAW append that does the same
    /// operations without the store — so the store's own overhead is a difference, not an opinion. The
    /// <c>FlushToDisk</c> arm answers the other question: whether the default path is paying an fsync.
    /// </summary>
    [Test, Explicit, Category("Performance"), Timeout(1_800_000)]
    public async Task Append_FixedCostAttribution(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;
        Console.WriteLine("══ The file-system floor of one append ══");

        using var root = new TempRoot();
        var id = DeterministicId(4);
        var store = new JsonlEventStore<ConformanceEvent>(root.Root);
        var version = await store.AppendAsync(id, 0, Seed(10));
        var streamPath = store.IdOnlyPathFor(id);

        var createDirectory = await MeasureAsync(
            () =>
            {
                Directory.CreateDirectory(root.Root);
                return Task.CompletedTask;
            },
            500
        );
        Console.WriteLine($"Directory.CreateDirectory (exists): {createDirectory.MedianUs:F2} µs");

        var exists = await MeasureAsync(
            () =>
            {
                _ = File.Exists(streamPath);
                return Task.CompletedTask;
            },
            500
        );
        Console.WriteLine($"File.Exists (a real stream):        {exists.MedianUs:F2} µs");

        var openClose = await MeasureAsync(
            () =>
            {
                using var probe = new FileStream(
                    streamPath,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.Read
                );
                return Task.CompletedTask;
            },
            500
        );
        Console.WriteLine($"FileStream open+close (ReadWrite):  {openClose.MedianUs:F2} µs");

        // A raw append: the same operations the store performs, on the same kind of file, with a 40-byte
        // payload — the floor this store is measured against.
        var rawPath = Path.Combine(root.Root, "raw-append.jsonl");
        var payload = new byte[40];
        var raw = await MeasureAsync(
            async () =>
            {
                await using var file = new FileStream(
                    rawPath,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.Read
                );
                file.Seek(0, SeekOrigin.End);
                await file.WriteAsync(payload);
                await file.FlushAsync();
            },
            AppendIterations
        );
        Console.WriteLine($"RAW append (open/seek/write/flush/close): {raw.MedianUs:F2} µs");

        var append = await MeasureAsync(
            async () => version = await store.AppendAsync(id, version, [new SSnapshotAdded(5)]),
            AppendIterations
        );
        Console.WriteLine(
            $"AppendAsync (1 event, same file):   {append.MedianUs:F2} µs "
                + $"({append.BytesPerOp:N0} B/op)"
        );
        Console.WriteLine(
            $"  ⇒ store overhead over the raw floor: {append.MedianUs - raw.MedianUs:F2} µs"
        );

        using var durableRoot = new TempRoot();
        var durable = new JsonlEventStore<ConformanceEvent>(
            durableRoot.Root,
            new JsonlEventStoreOptions { FlushToDisk = true }
        );
        var durableVersion = await durable.AppendAsync(id, 0, Seed(10));
        var fsync = await MeasureAsync(
            async () =>
                durableVersion = await durable.AppendAsync(
                    id,
                    durableVersion,
                    [new SSnapshotAdded(6)]
                ),
            100
        );
        Console.WriteLine(
            $"AppendAsync with FlushToDisk=true:  {fsync.MedianUs:F2} µs "
                + $"(⇒ the default path is {fsync.MedianUs / Math.Max(0.01, append.MedianUs):F1}x "
                + "cheaper, so it is not fsyncing)"
        );
    }

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // Corpus
    // ════════════════════════════════════════════════════════════════════════════════════════════

    /// <summary>One batch of <paramref name="count"/> events: one encode, one write, one flush.</summary>
    private static IDomainEvent[] Seed(int count)
    {
        var events = new IDomainEvent[count];
        for (var i = 0; i < count; i++)
            events[i] = new SSnapshotAdded(i);

        return events;
    }

    /// <summary><paramref name="count"/> streams of one event each, through the store itself.</summary>
    private static async Task SeedStreamsAsync(string root, int count, FileNameFormat format)
    {
        var store = new JsonlEventStore<ConformanceEvent>(
            root,
            new JsonlEventStoreOptions { FileNameFormat = format }
        );

        for (var i = 0; i < count; i++)
            await store.AppendAsync(DeterministicId(SeedBase + i), 0, [new SSnapshotAdded(i)]);
    }

    private static IEnumerable<Guid> FirstIds(int count)
    {
        for (var i = 0; i < count; i++)
            yield return DeterministicId(SeedBase + i);
    }

    /// <summary>
    /// A REPRODUCIBLE id per index, borrowed from <see cref="FileNameFormatPerf"/>: the same corpus on
    /// every machine and every run, so two reports are comparable and a slow number can be chased into a
    /// file name.
    /// </summary>
    private static Guid DeterministicId(int index) => new(index, 0x5EED, 0, 1, 2, 3, 4, 5, 6, 7, 8);

    // ════════════════════════════════════════════════════════════════════════════════════════════
    // Measurement
    // ════════════════════════════════════════════════════════════════════════════════════════════

    private readonly record struct Measurement(
        double MedianUs,
        double MinUs,
        double MaxUs,
        long BytesPerOp
    );

    /// <summary>
    /// <see cref="Warmups"/> untimed run, then <see cref="Samples"/> timed ones of
    /// <paramref name="iterations"/> calls each, returned by ascending median. A full collection precedes
    /// every timed sample: a sample that inherited the previous one's garbage would report a pause the
    /// machine decided, not the code. The <c>min</c>/<c>max</c> travel with the median because this box's
    /// cross-process noise is far larger than the effect most edits chase — a bare median would look like a
    /// property of the code.
    /// </summary>
    private static async Task<Measurement> MeasureAsync(Func<Task> operation, int iterations)
    {
        for (var i = 0; i < Warmups; i++)
            await operation();

        var samples = new double[Samples];
        long allocated = 0;

        for (var sample = 0; sample < Samples; sample++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            var before = GC.GetTotalAllocatedBytes(precise: true);
            var stopwatch = Stopwatch.StartNew();
            for (var i = 0; i < iterations; i++)
                await operation();
            stopwatch.Stop();

            // The PROCESS total, not this thread's: continuations run on the pool, and a per-thread
            // reading would report the caller's share of the machinery as zero.
            allocated = Math.Max(
                allocated,
                (GC.GetTotalAllocatedBytes(precise: true) - before) / Math.Max(1, iterations)
            );
            samples[sample] = stopwatch.Elapsed.TotalMicroseconds / Math.Max(1, iterations);
        }

        Array.Sort(samples);
        return new Measurement(samples[Samples / 2], samples[0], samples[^1], allocated);
    }

    /// <summary>One line per measurement: median (min, max), bytes — plain for a human or a log.</summary>
    private static void Report(string label, Measurement measurement) =>
        Console.WriteLine(
            $"{label}: {Milliseconds(measurement.MedianUs)} "
                + $"(min {Milliseconds(measurement.MinUs)}, max {Milliseconds(measurement.MaxUs)}), "
                + $"{measurement.BytesPerOp:N0} B/op"
        );

    /// <summary>Microseconds under a millisecond, milliseconds above it — no unit guessing in a report.</summary>
    private static string Milliseconds(double microseconds) =>
        microseconds >= 1_000 ? $"{microseconds / 1_000:F2} ms" : $"{microseconds:F2} µs";

    /// <summary>
    /// The corpus check: a duration means nothing if the call under it did not do the work. Thrown, not
    /// asserted — a benchmark reports, and the only failure worth raising is "the corpus is wrong".
    /// </summary>
    private static void Expect(int actual, int expected, string what)
    {
        if (actual != expected)
            throw new InvalidOperationException($"{what}: expected {expected}, got {actual}.");
    }
}

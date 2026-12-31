namespace PicoActor.EventStore.Jsonl;

/// <summary>
/// Durable, append-only event store: one file per aggregate, one JSON object per line, snapshots as
/// sidecars in <c>&lt;root&gt;-snapshots</c>. <c>&lt;root&gt;/&lt;id:D&gt;.jsonl</c> is the DEFAULT
/// layout; <see cref="FileNameFormat.TypePrefix"/> names the same content
/// <c>&lt;root&gt;/&lt;type&gt;-&lt;id:D&gt;.jsonl</c>, which is what lets an enumeration read the ids off
/// the names instead of opening every stream.
/// <para>
/// Serialization is PicoJetson source generation over the CONSUMER's base type: every concrete event
/// must be registered with <c>[PicoDerivedType]</c> on <typeparamref name="TEventBase"/> in the
/// assembly that declares it. The generator ignores type parameters, so this package cannot register
/// anything on the consumer's behalf — an unregistered event fails on the first write, loudly.
/// </para>
/// <para>
/// Single-process: one store instance per directory. Two instances in one process do not share gates,
/// and a concurrent write to the same stream fails with an <see cref="IOException"/> (file sharing) —
/// that is the documented outcome, not something retried.
/// </para>
/// <para>
/// THE EXCEPTION SURFACE. Beyond its own argument errors, this store raises
/// <see cref="InvalidOperationException"/> for the three shapes it must never merge or silently ignore:
/// </para>
/// <list type="bullet">
/// <item>
/// A directory that is ENTIRELY in the other naming format — no stream of the configured layout in it.
/// Every path that classifies the directory raises it: <see cref="ListAggregateIdsAsync"/>, the
/// construction of a <see cref="FileNameFormat.TypePrefix"/> store, and the FIRST observation of a
/// stream an <see cref="FileNameFormat.IdOnly"/> store does not have (<see cref="LoadAsync"/>,
/// <see cref="GetVersionAsync"/>, <see cref="OpenAsync"/>, <see cref="PeekFirstAsync"/>, an empty batch
/// and an append of a new id). Enumerating such a directory would report an empty system, which is how a
/// whole history disappears from view.
/// </item>
/// <item>
/// One aggregate id with a NON-EMPTY stream in BOTH layouts: two histories, and no append can tell which
/// one it belongs to.
/// </item>
/// <item>
/// One aggregate id under SEVERAL prefixes of the configured layout (a
/// <see cref="FileNameFormat.TypePrefix"/> directory): the prefix is fixed at creation, so the same
/// ambiguity applies.
/// </item>
/// <item>
/// A stream NAME occupied by a DIRECTORY: nothing can be opened or created at that path, and the honest
/// answer is neither "this aggregate is empty" (the read path) nor a bare sharing violation (the append
/// path) but the sentence that names what is in the way. Every member that resolves that id raises it,
/// in both formats, and it is the one case whose remedy is a file-system action of the operator's.
/// </item>
/// </list>
/// <para>
/// The remedy is always stated in the message: migrate the directory to one layout, move the files that
/// do not belong to this store out of it, set
/// <see cref="JsonlEventStoreOptions.FileNameFormat"/> to the layout the directory was WRITTEN with, or
/// move the directory that occupies a stream's name. Nothing is deleted, moved or merged on the caller's
/// behalf.
/// </para>
/// <para>
/// A root that cannot be READ is the fourth: the first pass that looks at it — the enumeration, the
/// construction of a <see cref="FileNameFormat.TypePrefix"/> store, or the lazy pass a first absent
/// stream triggers — raises <see cref="IOException"/> instead of answering "no events" (including when
/// the root exists as a FILE), and an <see cref="UnauthorizedAccessException"/> stays an
/// <see cref="UnauthorizedAccessException"/>. A lazy pass LATCHES it, so it costs one failed attempt,
/// never one per call.
/// </para>
/// </summary>
public sealed partial class JsonlEventStore<TEventBase>
    : IEventStore,
        IEventLogReader,
        IEventLogOffsetReader,
        IEventStoreEnumerator,
        IEventStoreSnapshot,
        IEventStoreSnapshotSections,
        IEventLogTailReader,
        IArchivedStreamStore,
        ICompactedEventStore
    where TEventBase : class, IEvent
{
    // The name grammar lives in JsonlNames: one spelling of the suffix for the store and the
    // classifier both.
    private const string StreamSuffix = JsonlNames.StreamSuffix;
    private const string SnapshotSuffix = ".snap";

    // The three states of the ONE lazy directory pass an IdOnly store performs. Three, not a bool: a
    // pass that threw must be RAISED AGAIN on every later observation instead of being remembered as
    // "already scanned" — that would turn a misconfigured root into a silently empty store.
    private const int LazyScanNotRun = 0;
    private const int LazyScanDone = 1;
    private const int LazyScanFailed = 2;

    private readonly string _root;
    private readonly string _snapshotRoot;
    private readonly string _archiveRoot;
    private readonly string _archiveSnapshotRoot;
    private readonly string _markRoot;
    private readonly string _segmentRoot;
    private readonly ConcurrentDictionary<Guid, ulong> _markBuckets = new();
    private readonly JsonlEventStoreOptions _options;
    private readonly ILogger? _logger;
    private readonly JsonlLockTable _locks;

    // The FROZEN event-type table (D8): the append path asks it which tag a bound type is written with,
    // the read path which type a tag deserializes into, and neither ever sees the mutable table the
    // options own — a store's accepted set is fixed at construction.
    private readonly EventTypeBindingsTable _bindings;

    // The id → type map TypePrefix resolution needs, because IEventStore carries only the aggregate id.
    // Never consulted under IdOnly, where the name IS the id.
    private readonly ConcurrentDictionary<Guid, string> _typeById = new();

    // Ids a classification pass saw under several different prefixes, with EVERY rival name found. The
    // prefix is fixed at creation, so two names for one id are two histories — an append must refuse
    // rather than merge them into whichever name the map happened to learn first. ALL of the rivals are
    // kept: a record that held one per id would drop the third name, and the operator would archive the
    // two files the message named and be refused again by the one it did not.
    private readonly ConcurrentDictionary<Guid, List<string>> _conflictingPrefixes = new();

    // THE SNAPSHOT CALIBRATION (I6/D2): the byte position each aggregate's LAST append ended at, keyed
    // by the version that append produced. Written by AppendAsync after its flush, consumed by
    // SaveSnapshotAsync only when the version matches — never recomputed from File.Length, which an
    // append between the flush and the snapshot would make describe a longer stream than the snapshot
    // covers. One small struct per id that appended in THIS process (the same boundedness as
    // _typeById: one entry per live aggregate), overwritten by that id's next append.
    //
    // The POSITION is only half of what a snapshot needs to record: SaveSnapshotAsync also measures the
    // bounded content witness of the bytes before it (see CoveredPrefixWitness), because a position alone
    // cannot tell this stream from a DIFFERENT history rewritten under it at the same geometry.
    private readonly ConcurrentDictionary<Guid, (ulong Version, long Offset)> _tailOffsets = new();

    private long _deserializedEvents;
    private long _offsetOpens;
    private long _tornTailLines;
    private long _skippedFileNames;
    private long _filesOpened;
    private long _directoryScans;
    private long _foreignFormatFiles;

    // THE COVERED-PREFIX WITNESS (I2): how much of a stream the snapshot's calibration is hashed
    // against. Two windows, 64 bytes at the start and 4096 bytes before the recorded position, so a
    // verification costs a fixed 4160 bytes read twice instead of a checksum of a 47 MB prefix — the
    // whole point of the fast path is that reading the covered history is what the rebuild does NOT do.
    private const int HeadWindowBytes = 64;
    private const int TailWindowBytes = 4096;

    // The ids a TypePrefix MISS already failed to resolve, so a host that probes streams it does not
    // have pays ONE directory pass per unknown id instead of one per probe.
    // IT SERVES THE READ PATH ONLY. An append that trusted a remembered absence would resolve the id to
    // "no stream" and fork a second name beside the one that is there (an external writer's file this
    // instance never scanned), so the append re-scans on a miss and never consults this cache.
    // CONCURRENT, not a HashSet under the scan gate: the ONE mutation the append hot path performs —
    // dropping the id its own append falsified — must not serialize on the gate a directory pass holds.
    // BOUNDED: past the capacity the whole set is emptied, because the pass it saves is worth less than
    // an unbounded allocation in the one path a probe loop drives.
    private const int MissingTypeCapacity = 4096;
    private readonly ConcurrentDictionary<Guid, byte> _missingTypes = new();
    private long _negativeCacheInvalidations;

    // One lock, one state and one latched failure: the whole cost of the IdOnly lazy pass, which is
    // read on every observation of a stream that is not there and written at most once per instance.
    // The SAME lock serializes a TypePrefix MISS — the other pass that must run at most once for a whole
    // burst of concurrent readers. No instance is both formats, so the two never contend for it.
    private readonly object _lazyScanGate = new();
    private int _lazyScanState = LazyScanNotRun;
    private Exception? _lazyScanFailure;

    /// <summary>
    /// Create a store rooted at <paramref name="rootDirectory"/>. The directory is created on the first
    /// WRITE, never here — a store that only reads must not litter the file system.
    /// </summary>
    /// <remarks>
    /// Construction is also the one place the event-type bindings are FROZEN, so it is the one place
    /// that can attest to them: when the frozen table is non-empty it logs exactly one
    /// <see cref="LogLevel.Info"/> line,
    /// <c>event type bindings: {RegisteredCount} registered ({FrameworkDefaultCount} framework-default)</c>,
    /// carrying the counts of the table THIS store reads. It is emitted LAST, so a construction that
    /// throws (a refused base, a doubly-registered type, a root the TypePrefix pass rejects) logs
    /// nothing — it never produced a store to attest to. The attestation line does not fail the
    /// construction either: it is the last thing the constructor does, the bindings are already frozen,
    /// and the store is complete without it. That guard covers THIS line and no other: under
    /// <see cref="FileNameFormat.TypePrefix"/> the constructor also runs the type-map pass, whose
    /// <c>ScanRoot</c> Warning goes to the same sink UNGUARDED — a sink that throws there still escapes
    /// the constructor. That hole is known and out of scope here (guarding every log call is a different
    /// contract); it is named so this one guarded line is not mistaken for the rule.
    /// </remarks>
    /// <exception cref="ArgumentException"><paramref name="rootDirectory"/> is null, empty or whitespace.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="JsonlEventStoreOptions.MaxAggregateLocks"/> is not positive.</exception>
    public JsonlEventStore(string rootDirectory, JsonlEventStoreOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rootDirectory);

        options ??= new JsonlEventStoreOptions();
        if (options.MaxAggregateLocks <= 0)
            throw new ArgumentOutOfRangeException(
                nameof(JsonlEventStoreOptions.MaxAggregateLocks),
                options.MaxAggregateLocks,
                $"{nameof(JsonlEventStoreOptions.MaxAggregateLocks)} must be greater than zero."
            );

        // The trailing separator is normalized BEFORE deriving anything from the root, so "data/" and
        // "data" name the same stream and the same -snapshots sibling.
        _root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(rootDirectory));
        _snapshotRoot = _root + "-snapshots";
        // The cold root defaults to the sibling <root>-archive and its snapshots to <archiveRoot>-snapshots:
        // exactly the layout an existing PicoAgent sidecar archive already has on disk, so that directory
        // is taken over in place (recognised, restored, never rewritten).
        if (options.ArchiveRoot is { } configuredArchiveRoot)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(
                configuredArchiveRoot,
                nameof(JsonlEventStoreOptions.ArchiveRoot)
            );
            _archiveRoot = Path.TrimEndingDirectorySeparator(
                Path.GetFullPath(configuredArchiveRoot)
            );
        }
        else
            _archiveRoot = _root + "-archive";

        _archiveSnapshotRoot = _archiveRoot + "-snapshots";
        _markRoot = _root + "-marks";

        // The compaction SEGMENT root: a sibling of the hot root (<root>-segments), like the snapshot
        // and mark siblings, and NEVER inside the cold archive root — that root's flat *.jsonl scan is
        // the terminal-stream archive, and segment files there would pollute ListArchivedAsync.
        if (options.SegmentRoot is { } configuredSegmentRoot)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(
                configuredSegmentRoot,
                nameof(JsonlEventStoreOptions.SegmentRoot)
            );
            _segmentRoot = Path.TrimEndingDirectorySeparator(
                Path.GetFullPath(configuredSegmentRoot)
            );
        }
        else
            _segmentRoot = _root + "-segments";

        if (
            _segmentRoot == _root
            || _segmentRoot == _snapshotRoot
            || _segmentRoot == _archiveRoot
            || _segmentRoot == _archiveSnapshotRoot
            || _segmentRoot == _markRoot
        )
        {
            throw new ArgumentException(
                $"'{nameof(JsonlEventStoreOptions.SegmentRoot)}' resolved to '{_segmentRoot}', which "
                    + "is already a root this store owns (the store root, snapshot, archive or mark "
                    + "root). Point it at a directory of its own.",
                nameof(options)
            );
        }

        _locks = new JsonlLockTable(options.MaxAggregateLocks);
        _options = options;
        _logger = options.Logger;

        // ── Event-type bindings (D1/D1b/D5/D8) ──────────────────────────────────────────────────────
        // A base the framework's own terminal events already satisfy is refused FIRST, before anything
        // is frozen: an interface base cannot carry [PicoDerivedType] at all, and a base that
        // SagaCompleted/SagaFailed already derive from would make them ordinary TEventBase events AND
        // bound ones — two routes to one type, which is how an event ends up with two tags.
        if (
            typeof(TEventBase).IsAssignableFrom(typeof(SagaCompleted))
            || typeof(TEventBase).IsAssignableFrom(typeof(SagaFailed))
        )
        {
            // An INTERFACE base is named first when it is the one that was chosen: [PicoDerivedType] is a
            // TYPE attribute, so no registration can be declared on an interface and no polymorphic
            // serializer could ever be generated for it — such a store could neither write nor read a
            // single line, and the operator has to be told the KIND of type is wrong, not that a
            // registration line is missing.
            var kind = typeof(TEventBase).IsInterface
                ? $"{typeof(TEventBase).FullName} is an interface, and a registration is declared ON a "
                    + "base TYPE: [PicoDerivedType] cannot be put on an interface, so PicoJetson could "
                    + "generate no polymorphic serializer for it. "
                : string.Empty;

            throw new InvalidOperationException(
                $"JsonlEventStore<{typeof(TEventBase).FullName}> cannot use that type as its event base: "
                    + kind
                    + "the framework's terminal events PicoActor.Abs.SagaCompleted and SagaFailed are "
                    + "assignable to it, so they would be both an ordinary event and a bound one. Use a "
                    + "CLASS base of your own and let "
                    + "JsonlEventStoreOptions.EventTypeBindings carry the framework events."
            );
        }

        // The store is the ONLY owner of the framework defaults, and it seeds them inside the SAME
        // critical section that freezes the table: a consumer that bound SagaCompleted to its own tag
        // keeps it (the seeds use TryAdd), FrameworkDefaultCount reports what was APPLIED rather than
        // what the framework ships, and a concurrent second construction sees the frozen table instead
        // of seeding it twice.
        // A bound type that is ALSO a TEventBase is refused: one type, one registration (D5). The check
        // runs on the CANDIDATE table inside the critical section that freezes it and BEFORE anything is
        // committed, so a refusal leaves the options exactly as they were: still bindable, and still
        // constructible over once the offending line is gone. Refusing AFTER the freeze poisoned the one
        // object the operator has to fix — the table took no further binding, and the seeds the refused
        // construction had already applied stayed counted in an options instance no store ever read.
        // It has to see the SEEDED table, because the framework defaults are bindings too.
        _bindings = options.EventTypeBindings.Freeze(
            typeof(JsonlEventStore<TEventBase>).FullName!,
            static bindings =>
            {
                bindings.TryAddDefault<SagaCompleted>(FrameworkEventTags.SagaCompleted);
                bindings.TryAddDefault<SagaFailed>(FrameworkEventTags.SagaFailed);
            },
            table =>
            {
                foreach (var bound in table.BoundTypes)
                {
                    if (typeof(TEventBase).IsAssignableFrom(bound))
                    {
                        // ONE remedy, and the reachable one. The message used to offer a second —
                        // "register the event's own base type as the store's generic argument" — which is
                        // precisely the configuration that just failed, because the generic argument
                        // ALREADY is that type's base. The registration is the redundant half, so deleting
                        // it is the whole fix.
                        throw new InvalidOperationException(
                            $"{bound.FullName} is bound in "
                                + $"{nameof(JsonlEventStoreOptions)}.{nameof(JsonlEventStoreOptions.EventTypeBindings)} "
                                + $"and is also a {typeof(TEventBase).FullName}: a type is registered ONCE, "
                                + "because its tag is what a reader dispatches on. Delete the "
                                + $"Add<{bound.Name}>(...) line - the event's base type already covers it."
                        );
                    }

                    // The other way a binding can take a tag that already has an owner, and the SILENT
                    // one (I1): the bound type cannot derive from TEventBase, but the TAG it was given
                    // already belongs to a [PicoDerivedType] registration on TEventBase. The READ path
                    // asks the bindings FIRST (DeserializeLine tries the tag's binding before it falls
                    // back to the polymorphic reader), so the damage lands on the base's OWN lines: every
                    // line already on disk under that tag is deserialized as the BOUND type, and the
                    // event type and members the base wrote are gone. Nothing on the write side can
                    // notice — it splices whatever tag it was given.
                    // The probe runs on the CANDIDATE table, i.e. against the tags this store will really
                    // carry (framework defaults included), and before the freeze is committed.
                    if (table.TryGetTag(bound, out var boundTag))
                        ThrowIfBaseReaderNamesTheTag(boundTag, bound);
                }
            }
        );

        // A TypePrefix store learns its map from ONE filename pass. IdOnly pays nothing here: the id
        // alone is the name, so there is nothing to learn.
        if (_options.FileNameFormat == FileNameFormat.TypePrefix)
            ScanTypeMap();

        // ── The start-up self-attestation (D7) ──────────────────────────────────────────────────────
        // ONE Info line per store, carrying what was FROZEN — so an operator reading a boot log can tell
        // what this process routes without probing the store, and a boot check can compare the two
        // numbers against what the deployment declared. It is the LAST thing the constructor does: a
        // construction that throws (a refused base, a doubly-registered type, or a root the TypePrefix
        // pass diagnoses) attests to NOTHING, because no store came into being — a line about a table
        // nothing holds would be worse than a silent start-up.
        // The counts are the table's own frozen values, not a re-read of the mutable options table.
        // NO GUARD, deliberately: the seeds are TryAddDefault'ed inside the freeze itself, so the frozen
        // table can never be empty — a `Count > 0` check here is a branch no store can reach, and one
        // that would silently swallow the line the day a third entry point makes it reachable. The
        // attestation is unconditional: one store, one line.
        // Typed as string deliberately: the message is a FINISHED sentence, not a format template a
        // sink may re-render, and its text is the contract a boot check matches on.
        var report =
            $"event type bindings: {_bindings.Count} registered "
            + $"({_bindings.FrameworkDefaultCount} framework-default)";
        // THE SINK IS GUARDED (M8); the TABLE is not — that part is deliberate, see above. The bindings are
        // FROZEN by now and the copy is committed, so a logger that throws (a full disk, a closed
        // connection, a broken formatter) would turn a completed, usable store into a failed construction
        // AND leave the operator with an options instance that accepts no further binding: a store that
        // never existed, over options that can never be fixed. A sink is foreign code that receives a
        // finished sentence and returns nothing, so its failure stays its own. The catch is deliberately
        // broad for the same reason — a sink's cancellation is not this store's either.
        try
        {
            _logger?.Info(report);
        }
        catch (Exception)
        {
            // silent: a log sink's failure must not become the store's. See above.
        }
    }

    /// <summary>
    /// The FROZEN binding table this store was constructed with: the framework defaults plus every
    /// consumer binding, as the store sees them. Internal — the public report is the two counters on
    /// <see cref="EventTypeBindings"/>.
    /// </summary>
    internal EventTypeBindingsTable Bindings => _bindings;

    /// <summary>Events this store has DESERIALIZED (a load or a cursor move), not lines it has read.</summary>
    internal long DeserializedEventCount => Interlocked.Read(ref _deserializedEvents);

    /// <summary>
    /// How many times a snapshot's recorded byte offset was ACCEPTED and used to skip the line scan
    /// (spec 2026-11-19). It is the fast path's own witness: a rebuild that fell back — no offset in the
    /// header, or an offset this store refused — leaves it where it was, so a test can say which of the
    /// two paths a recovery actually took instead of guessing from timings. Counted AFTER the handle is
    /// open and the position is verified: a refused offset is not an open.
    /// </summary>
    internal long OffsetOpens => Interlocked.Read(ref _offsetOpens);

    /// <summary>Unterminated final lines seen and ignored — one per crash-torn append.</summary>
    internal long TornTailLines => Interlocked.Read(ref _tornTailLines);

    /// <summary>
    /// Directory entries a classification pass skipped because they are not streams of the configured
    /// format: a foreign entry (a README, a lease, a backup) or the configured shape with an unparseable
    /// id. One per FILE, each with its own warning.
    /// </summary>
    internal long SkippedFileNames => Interlocked.Read(ref _skippedFileNames);

    /// <summary>
    /// Stream files this store has OPENED for reading (a load, a cursor move, a count, a peek). Written
    /// in one place — the read path — so the counter measures what an enumeration actually costs: under
    /// <see cref="FileNameFormat.IdOnly"/> one open per stream, under
    /// <see cref="FileNameFormat.TypePrefix"/> none at all.
    /// </summary>
    internal long FilesOpened => Interlocked.Read(ref _filesOpened);

    /// <summary>
    /// Directory CLASSIFICATION passes this store has performed. EVERY enumeration pays one in both
    /// formats, because the pass is where a foreign name, an unparseable id, the other layout and a
    /// whole-directory misconfiguration are diagnosed. A <see cref="FileNameFormat.TypePrefix"/> store
    /// pays one more at construction (to learn the <c>id → type</c> map) and one per resolved miss — and
    /// the TWO paths pay it differently, which is the whole point of the negative cache: a READ remembers
    /// the miss, so probes of ONE absent id cost a pass once (single-flight inside the gate; a DIFFERENT
    /// absent id pays a pass of its own), while
    /// an APPEND never trusts that memory and re-scans, because a remembered absence is not evidence that
    /// the stream is still absent.
    /// <para>
    /// <see cref="FileNameFormat.IdOnly"/> pays exactly ONE more, and only lazily: at the FIRST
    /// observation of a stream it does not have (a load, a version, a cursor, a peek, an empty batch, or
    /// an append of a new id). A store that only ever touches streams it already has never looks at the
    /// directory at all.
    /// </para>
    /// <para>
    /// A MISS's pass is TARGETED (<see cref="ScanOneId"/>): the question is about ONE id, so a single
    /// pattern-filtered enumeration answers it instead of materialising and sorting the whole directory.
    /// The COUNT is unchanged — still one pass per distinct resolved miss — which is why the tests that pin
    /// the count still pin it while the per-pass cost is what moved.
    /// </para>
    /// </summary>
    internal long DirectoryScans => Interlocked.Read(ref _directoryScans);

    /// <summary>
    /// Directory entries this store has classified as a stream in the OTHER naming format, summed over
    /// every pass — MONOTONIC, because it is the gate the <see cref="FileNameFormat.IdOnly"/> duplicate
    /// guard reads: once any scan has seen another layout in this directory, appends pay for one check
    /// per id; a pure single-format directory never does.
    /// <para>
    /// It counts NAMES, not histories — that is what the gate above needs, since every foreign entry is
    /// worth reporting. The whole-directory diagnosis is the OTHER question and uses the other count
    /// (<c>otherNonEmpty</c>: the foreign entries that are not ZERO-LENGTH): a directory whose only
    /// foreign names are failed-append leftovers holds no history at all, so it is an empty store, not a
    /// misconfigured one. Non-zero here with ZERO configured-format names is therefore ambiguous on its
    /// own; the throw is decided by histories.
    /// </para>
    /// </summary>
    internal long ForeignFormatFiles => Interlocked.Read(ref _foreignFormatFiles);

    /// <summary>Live per-aggregate gate entries.</summary>
    internal int LockEntryCount => _locks.Count;

    /// <summary>
    /// Remembered misses this store has dropped because a successful append of THAT id falsified them.
    /// PER ID and never wholesale: an append that learns a new prefix says nothing about another id's
    /// absence, and the drop is a <see cref="ConcurrentDictionary{TKey,TValue}.TryRemove"/> that takes no
    /// global lock — the append hot path must not serialize on the scan gate for a cache it never reads.
    /// Under <see cref="FileNameFormat.IdOnly"/> no miss is ever REMEMBERED (the name is the id, so a
    /// read never looks at the directory) and none is ever dropped, so the counter is identically zero
    /// there.
    /// </summary>
    internal long NegativeCacheInvalidations => Interlocked.Read(ref _negativeCacheInvalidations);

    /// <inheritdoc/>
    /// <remarks>
    /// The ORDER is the contract: read-only witness, version, torn-tail truncate, ONE write, flush,
    /// cache update. A rejected append never changes the stream's content (a missing stream may be left
    /// as a zero-length file, which enumeration skips), and the cache is what makes the steady state
    /// O(1) per append instead of a rescan.
    /// <para>
    /// An append is also where a misconfigured root is diagnosed, because a host that only appends by id
    /// never enumerates: a directory that is entirely in the other naming format raises
    /// <see cref="InvalidOperationException"/> BEFORE a byte is written (otherwise the store would fork a
    /// second history beside the file it cannot see). The same exception refuses the two ambiguous
    /// shapes — an aggregate with a non-empty stream in both layouts, and an aggregate with several
    /// prefixes — and a stream name occupied by a directory. The remedy is named in the message: migrate
    /// the directory, move the files that do not belong to this store out of it, or set
    /// <see cref="JsonlEventStoreOptions.FileNameFormat"/>.
    /// </para>
    /// </remarks>
    public async ValueTask<ulong> AppendAsync(
        Guid actorId,
        ulong expectedVersion,
        IReadOnlyList<IEvent> events
    )
    {
        ArgumentNullException.ThrowIfNull(events);

        // The gate comes FIRST: the path is resolved INSIDE it, because resolving a new id's path is
        // what claims that id's prefix — and, under IdOnly, what pays the one lazy pass.
        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync().ConfigureAwait(false);
        try
        {
            // 0. An ARCHIVED stream is closed to appends. Checked under the per-actor gate so an
            //    archive and an append for the same id serialize: without this the hot node gone
            //    would look like a new stream and fork a second history beside the cold half.
            if (FindColdPath(actorId) is { } archivedPath)
                throw ArchivedRefusal(actorId, archivedPath);

            // 1. An empty batch is an append that writes nothing, NOT a bypass: it resolves its path
            //    the same way a writing append does (map, then the TypePrefix root pass), and the
            //    version check that follows validates a HELD stream's expectedVersion in both formats.
            //    Only the duplicate guard and the write are skipped — there is nothing to write and
            //    nothing to create.
            //    Its path is resolved by the APPEND path's resolver (and so is a writing append's,
            //    below): a remembered miss is not an answer for an append, which re-scans instead of
            //    forking a second name beside the stream it never saw.
            if (events.Count == 0)
                return EmptyAppend(actorId, expectedVersion, AppendingPathFor(actorId), entry);

            // 2. A non-empty batch knows its TYPE before its path: the prefix is events[0]'s concrete
            //    type name (its backtick arity kept, exactly as Type.Name reports it — never FullName),
            //    so an id can never be given the meaningless "-<guid>.jsonl" an EMPTY prefix would form.
            var typeName = events[0].GetType().Name;

            // 3. Resolving the path is also the observation of a MISSING stream, which is the one
            //    moment an IdOnly store pays its lazy pass: a host that only appends by id must still
            //    learn that its whole directory is in the other layout before it forks a second stream.
            //    A TypePrefix miss has already paid for its own pass inside AppendingPathFor — and an
            //    append does NOT take the read path's remembered absence for an answer: it re-scans,
            //    because the miss may have been recorded before another process created this id's stream.
            //    That pass is the price of a MISS, not of an append: an id the map KNOWS costs no pass
            //    here at all (B1c pins it), and a REFUSED append pays exactly the one pass it spent
            //    resolving the id (B9 pins it).
            var existing = AppendingPathFor(actorId);
            if (existing is null || !File.Exists(existing))
            {
                // A name occupied by a DIRECTORY is not an absent stream: appending would fail on the
                // directory handle, so the refusal names the real obstacle before anything is created.
                ThrowIfOccupiedByDirectory(existing);
                ObserveMissingStream();
            }

            // 4. A NEW id takes the name its first event gives it; an EXISTING stream keeps the prefix
            //    it was created with, whatever this batch's first event happens to be called.
            var streamPath = existing ?? PathForNew(actorId, typeName);

            // 5. Two histories for ONE id are never merged. Under TypePrefix the other layout's name is
            //    derived from the id (one stat); under IdOnly the check costs a directory pass and is
            //    gated on a scan having seen another layout here. Either way it runs BEFORE the encode,
            //    so a refused append has touched no file.
            GuardAmbiguousStream(actorId, streamPath);

            // 6. Every element must be the declared base type, and the batch is encoded as ONE buffer
            //    before anything reaches the disk — a serialization failure creates no file at all.
            var payload = Encode(events, streamPath);

            Directory.CreateDirectory(_root);

            await using var stream = new FileStream(
                streamPath,
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.Read
            );

            // 7. Length witness: a length the cache did not count at means somebody else wrote here.
            //    Refuse unconditionally and re-seed — never merge two histories.
            var length = stream.Length;
            var scanReportedTornTail = false;
            if (!entry.Seeded)
            {
                var seed = ScanStream(stream, fromVersion: 1, streamPath);
                entry.Seed(seed.End, length);
                scanReportedTornTail = seed.TornTail;
            }
            else if (entry.Length != length)
            {
                var observed = ScanStream(stream, fromVersion: 1, streamPath);
                entry.Seed(observed.End, length);
                throw new ConcurrencyException(actorId, expectedVersion, entry.Count);
            }

            // 8. Optimistic concurrency against the counted version.
            if (entry.Count != expectedVersion)
                throw new ConcurrencyException(actorId, expectedVersion, entry.Count);

            // 9. Torn-tail repair: truncate the unterminated fragment, never terminate it. Terminating
            //    would publish half an event as if it had been committed. The report is part of the
            //    repair, not of the SCAN: this branch is reached with an already-SEEDED cache (a
            //    refused append seeded the length of the torn file), so no scan here saw the fragment
            //    and a silent truncation would drop bytes with no warning and no counter — the one
            //    thing this store's corruption policy never does. When a scan in THIS call already
            //    reported it, that report stands and this one is not duplicated.
            if (length > 0 && !EndsWithNewline(stream, length))
            {
                if (!scanReportedTornTail)
                    ReportTornTail(streamPath);

                stream.SetLength(FindLastNewline(stream, length));
            }

            // 10. ONE write over the encoded bytes, then a flush the append contract can wait for.
            stream.Seek(0, SeekOrigin.End);
            await stream.WriteAsync(payload, CancellationToken.None).ConfigureAwait(false);
            await stream.FlushAsync(CancellationToken.None).ConfigureAwait(false);
            if (_options.FlushToDisk)
                stream.Flush(flushToDisk: true);

            // 11. The cache describes the file as it now is.
            var version = entry.Count + (ulong)events.Count;
            entry.Seed(version, stream.Length);

            // ... and so does the snapshot calibration. The position comes from THIS append's own
            // handle, in the step that produced the version: it is the offset at which the first event
            // AFTER this version starts. A File.Length read later — at snapshot time — would be a
            // different number as soon as one more append landed, so it is never used.
            _tailOffsets[actorId] = (version, stream.Position);

            // The tail mark: (version, byte length, witness) so a later tail read learns the stream's
            // event count without counting every line. Written at most every MarkStride events (and on
            // the first append of this instance), validated on read, and never allowed to fail an append.
            UpdateTailMark(actorId, streamPath, version, stream.Position);

            // The prefix is fixed at CREATION: the map learns it once the bytes are on disk, so an id
            // that is later recreated keeps pointing at the file its first event named. It learns
            // through the SAME primitive a classification pass uses, so a rival prefix that appeared
            // while this append was encoding is REGISTERED as a conflict instead of being dropped —
            // a silent TryAdd would leave two names for one id with the guard none the wiser.
            if (existing is null)
            {
                LearnPrefix(actorId, typeName);

                // ... and the read path's memory of this id is now false: drop THAT entry, and only it.
                // No gate, no wholesale clear — an append of a new id falsifies no other id's absence.
                ForgetMissingType(actorId);
            }

            return version;
        }
        catch (ConcurrencyException)
        {
            // Content untouched: a witness mismatch has already re-seeded the cache, and a plain
            // version mismatch leaves a valid observation alone.
            throw;
        }
        catch
        {
            // A failed write may have flushed partial bytes, so the cache no longer describes the file.
            entry.Invalidate();
            throw;
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <summary>
    /// The empty-batch path: a READ-ONLY witness (no file is created, no torn tail is repaired), then
    /// the version check, then nothing. <c>InMemoryEventStore</c> behaves the same way.
    /// </summary>
    private ulong EmptyAppend(
        Guid actorId,
        ulong expectedVersion,
        string? path,
        JsonlLockEntry entry
    )
    {
        var (count, length) = Inspect(path);

        if (!entry.Seeded)
            entry.Seed(count, length);
        else if (entry.Length != length)
        {
            entry.Seed(count, length);
            throw new ConcurrencyException(actorId, expectedVersion, count);
        }

        if (entry.Count != expectedVersion)
            throw new ConcurrencyException(actorId, expectedVersion, entry.Count);

        return entry.Count;
    }

    /// <summary>
    /// Observe a stream WITHOUT creating or repairing anything: (count, length), 0/0 when absent. An
    /// absent stream is an OBSERVATION like any other, so under <see cref="FileNameFormat.IdOnly"/> this
    /// is also where the single lazy pass runs — an EMPTY batch for an id the store has never written
    /// diagnoses a misconfigured root instead of reporting version 0.
    /// </summary>
    private (ulong Count, long Length) Inspect(string? path)
    {
        // A null path is "this format has no stream for the id" — the same observation as a missing
        // file, and it must not create one.
        if (path is null || !File.Exists(path))
        {
            ThrowIfOccupiedByDirectory(path);
            ObserveMissingStream();
            return (0UL, 0L);
        }

        FileStream stream;
        try
        {
            stream = OpenRead(path);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            // The file was there for the check above and gone for the open: an empty batch interrupted by
            // a deletion is a MISSING stream, not a failure — the answer is the same one the check above
            // gives, and an observation under IdOnly is where a misconfigured root is diagnosed.
            ObserveMissingStream();
            return (0UL, 0L);
        }

        using (stream)
        {
            var length = stream.Length;
            return (ScanStream(stream, fromVersion: 1, path).End, length);
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Fully materialized on purpose: the contract permits a lazy view, and this store chooses eager so
    /// a caller may index the list after the store's handle is closed. A rebuild that must not pay for
    /// the head uses <see cref="OpenAsync"/> instead.
    /// <para>
    /// A load is also an OBSERVATION of a stream that is not there, so under
    /// <see cref="FileNameFormat.IdOnly"/> it is the first call that can diagnose a misconfigured root:
    /// a directory entirely in the other naming format raises <see cref="InvalidOperationException"/>
    /// instead of answering "no events" (and an unreadable root raises <see cref="IOException"/>). The
    /// failure is latched — one directory pass in total, then the same exception on every later call.
    /// </para>
    /// </remarks>
    public async ValueTask<IReadOnlyList<IEvent>> LoadAsync(Guid actorId)
    {
        var path = ExistingPathFor(actorId);
        if (path is null)
            return Array.Empty<IEvent>();

        var events = new List<IEvent>();
        await using var stream = OpenRead(path);
        // Skip a compacted stream's header line (no header -> position stays 0).
        JsonlStreamHeader.ReadAtStart(stream);
        var scanner = new JsonlLineScanner(stream);

        while (await scanner.MoveNextAsync(CancellationToken.None).ConfigureAwait(false))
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

    /// <inheritdoc/>
    /// <remarks>
    /// "No first event" has three causes and this member returns null for all of them: an absent stream,
    /// an empty file and a first line that is not a deserializable event. An absent stream is an
    /// OBSERVATION, so under <see cref="FileNameFormat.IdOnly"/> a peek of an id the store does not have
    /// can raise the same <see cref="InvalidOperationException"/> a misconfigured root raises everywhere
    /// else — once, latched — and an unreadable root raises <see cref="IOException"/>.
    /// </remarks>
    public async ValueTask<IEvent?> PeekFirstAsync(Guid actorId)
    {
        var path = ExistingPathFor(actorId);
        if (path is null)
            return null;

        await using var stream = OpenRead(path, UnbufferedBytes);
        var header = JsonlStreamHeader.ReadAtStart(stream);

        // A compacted stream's logical first event: version 1 from the first retained segment while it
        // covers version 1. Retention deleting that segment moves the answer to the hot slice's first
        // event below — "the earliest event still HELD".
        if (header.BaseVersion > 0)
        {
            var manifest = ReadManifestCore(actorId);
            if (manifest is { Segments.Count: > 0 } && manifest.Segments[0].FromVersion == 0)
            {
                var first = await ReadSegmentCoreAsync(
                        actorId,
                        manifest.Segments[0],
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
                if (first.Count > 0)
                    return first[0];
            }
        }

        return await ReadFirstEventFromAsync(stream, path).ConfigureAwait(false);
    }

    /// <summary>
    /// <see cref="PeekFirstAsync"/>, for a caller that already HOLDS the stream's path — the enumeration
    /// pass, whose directory entry carried it.
    /// <para>
    /// The only thing skipped is the re-observation: <see cref="ExistingPathFor"/> would rebuild the path
    /// from the id (three string allocations) and ask <see cref="File.Exists"/> — one stat per stream —
    /// for an answer the caller's own pass just produced. Nothing else moves: <see cref="OpenRead"/> is
    /// still the one place a handle is opened and <see cref="FilesOpened"/> is still counted there, so an
    /// enumeration opens exactly the streams it always opened.
    /// </para>
    /// <para>
    /// A stream that VANISHED between the pass and this open answers null, which is what the discarded
    /// <see cref="File.Exists"/> would have reported. For the same reason the misconfiguration pass that
    /// <see cref="ExistingPathFor"/> would have re-observed is not run: the caller's own pass ran it —
    /// and raised whatever it had to raise — before that entry was handed over.
    /// </para>
    /// </summary>
    private async ValueTask<IEvent?> PeekFirstAtAsync(string path)
    {
        FileStream stream;
        try
        {
            // Unbuffered: this open exists to read ONE small block and stop.
            stream = OpenRead(path, UnbufferedBytes);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
        catch (UnauthorizedAccessException) when (Directory.Exists(path))
        {
            // The name is a DIRECTORY now (it was a file when the pass saw it): the read path's own
            // directory guard is the answer, because this call site could not open it either.
            ThrowIfOccupiedByDirectory(path);
            return null;
        }

        await using var handle = stream;
        JsonlStreamHeader.ReadAtStart(handle);
        return await ReadFirstEventFromAsync(handle, path).ConfigureAwait(false);
    }

    /// <summary>
    /// Read the first deserializable event of the stream from its CURRENT position (after a header line
    /// when there is one). The pooled buffer is the size of the question and the answer is a view, so a
    /// peek pays one small read and no per-line copy.
    /// </summary>
    private async ValueTask<IEvent?> ReadFirstEventFromAsync(FileStream stream, string path)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(JsonlLineScanner.FirstLineBytes);
        try
        {
            var scanner = new JsonlLineScanner(stream, buffer, syncReads: true);

            while (await scanner.MoveNextAsync(CancellationToken.None).ConfigureAwait(false))
            {
                if (!scanner.CurrentTerminated)
                    return null;

                var line = scanner.CurrentSpan;
                if (JsonlLines.IsBlank(line))
                    continue;

                try
                {
                    return DeserializeLine(line, path);
                }
                catch (Exception ex) when (ex is FormatException or InvalidOperationException)
                {
                    // The IEventStore contract for this member is "null when the stream yields no
                    // deserializable event": an unclassifiable FIRST line does not abort boot. The loader
                    // is where corruption is loud.
                    _logger?.Warning(
                        $"The first line of '{path}' is not a deserializable event: {ex.Message}"
                    );
                    return null;
                }
            }

            return null;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// The LOGICAL stream kind of one stream file in ONE open: the header's persisted kind for a
    /// compacted stream (zero event parsing), otherwise the concrete type of the first deserializable
    /// event — the same answer <see cref="PeekFirstAtAsync"/> produced for enumeration. Null when the
    /// file vanished, has a damaged header or yields no first event.
    /// </summary>
    private async ValueTask<string?> StreamKindAtAsync(string path)
    {
        FileStream stream;
        try
        {
            stream = OpenRead(path, UnbufferedBytes);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
        catch (UnauthorizedAccessException) when (Directory.Exists(path))
        {
            ThrowIfOccupiedByDirectory(path);
            return null;
        }

        await using var handle = stream;
        try
        {
            var header = JsonlStreamHeader.ReadAtStart(handle);
            if (header.Kind is { Length: > 0 } kind)
                return kind;
        }
        catch (InvalidDataException ex)
        {
            _logger?.Warning(
                $"The first line of '{path}' is not a readable stream header: {ex.Message}"
            );
            return null;
        }

        var first = await ReadFirstEventFromAsync(handle, path).ConfigureAwait(false);
        return first?.GetType().Name;
    }

    /// <inheritdoc/>
    ValueTask<IEvent?> IEventLogReader.PeekFirstAsync(Guid actorId, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        return PeekFirstAsync(actorId);
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Version 0 means "no events in this layout", not "the store is fine": an absent stream is an
    /// observation, so under <see cref="FileNameFormat.IdOnly"/> this call can raise the
    /// misconfigured-root <see cref="InvalidOperationException"/> (latched) and an unreadable root raises
    /// <see cref="IOException"/>. An argument error is never hidden behind an observation.
    /// </remarks>
    public ValueTask<ulong> GetVersionAsync(Guid actorId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var path = ExistingPathFor(actorId);
        if (path is null)
            return new ValueTask<ulong>(0UL);

        using var stream = OpenRead(path);
        return new ValueTask<ulong>(ScanStream(stream, fromVersion: 1, path).End);
    }

    /// <inheritdoc/>
    /// <remarks>
    /// The version argument is validated FIRST: <c>fromVersion == 0</c> is an
    /// <see cref="ArgumentOutOfRangeException"/> whether or not the aggregate exists. Past that, an absent
    /// stream yields an empty cursor — but it is an observation, so under
    /// <see cref="FileNameFormat.IdOnly"/> it can raise the misconfigured-root
    /// <see cref="InvalidOperationException"/> (latched) and an unreadable root raises
    /// <see cref="IOException"/>.
    /// </remarks>
    public ValueTask<IEventCursor> OpenAsync(
        Guid actorId,
        ulong fromVersion,
        CancellationToken ct = default
    )
    {
        // Version 0 does not exist: versions are 1-based.
        if (fromVersion == 0)
            throw new ArgumentOutOfRangeException(
                nameof(fromVersion),
                fromVersion,
                "fromVersion is 1-based."
            );

        ct.ThrowIfCancellationRequested();

        // The path is resolved AFTER the version check: fromVersion == 0 is an argument error in both
        // formats, whether or not the aggregate exists.
        var path = ExistingPathFor(actorId);
        if (path is null)
            return new ValueTask<IEventCursor>(JsonlCursor.Empty(fromVersion));

        var stream = OpenRead(path);
        try
        {
            var header = JsonlStreamHeader.ReadAtStart(stream);
            // Absolute fromVersion; at/below the base skips the archived prefix, so the hot-relative
            // position is (first - base).
            var first = Math.Max(fromVersion, header.BaseVersion + 1);
            var scan = ScanHotSlices(
                stream,
                first - header.BaseVersion,
                header,
                stream.Position,
                path
            );
            stream.Position = scan.Offset;

            var end = scan.End;
            // Clamped BEFORE the subtraction: past the end is a legal empty cursor (the rollback path
            // opens at snapshot.Version + 1) whose End is still the real absolute end.
            var capacity = end >= first ? end - first + 1 : 0;

            return new ValueTask<IEventCursor>(
                new JsonlCursor(
                    stream,
                    end,
                    capacity,
                    first,
                    line => DeserializeLine(line, path),
                    () => ReportTornTail(path)
                )
            );
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    /// <inheritdoc/>
    ValueTask<IEventCursor?> IEventLogOffsetReader.OpenAtOffsetAsync(
        Guid actorId,
        long byteOffset,
        ulong firstVersion,
        CancellationToken ct
    ) => OpenAtOffsetAsync(actorId, byteOffset, firstVersion, ct);

    /// <summary>
    /// The SEEK open (D4): a cursor over the events from <paramref name="byteOffset"/> on, numbered from
    /// <paramref name="firstVersion"/>. The lines before the position are never read — not as events and
    /// not as a count — which is the whole point: a stream whose snapshot covers all but its last
    /// megabytes costs one seek and one tail read instead of a full pass of line numbering.
    /// <para>
    /// The position is VERIFIED, because it comes from a snapshot that may describe another file, an
    /// older stream or a truncated one (I2: an offset is advisory). Only a position that is the first
    /// byte of a line inside THIS file is believed. Anything else — past the end, inside a line, on a
    /// carriage return — is refused with ONE warning and a <see langword="null"/> cursor, never an
    /// exception: the caller's answer to <see langword="null"/> is today's version open, so a refusal
    /// costs speed and nothing else.
    /// </para>
    /// <para>
    /// <see cref="IEventCursor.End"/> is <see cref="ulong.MaxValue"/>: this open counts nothing, so the
    /// length is derived by the caller from the events it actually reads (I4). Reporting the scan open's
    /// <c>End</c> here would mean the scan this method exists to avoid.
    /// </para>
    /// </summary>
    private ValueTask<IEventCursor?> OpenAtOffsetAsync(
        Guid actorId,
        long byteOffset,
        ulong firstVersion,
        CancellationToken ct
    )
    {
        // Version 0 does not exist (versions are 1-based) and a negative position is nonsense: both are
        // the CALLER's mistakes, so they throw instead of degrading.
        if (firstVersion == 0)
            throw new ArgumentOutOfRangeException(
                nameof(firstVersion),
                firstVersion,
                "firstVersion is 1-based."
            );

        ArgumentOutOfRangeException.ThrowIfNegative(byteOffset);

        ct.ThrowIfCancellationRequested();

        // An absent stream is an observation like every other read, so this is the READ path's resolver:
        // a misconfigured root is diagnosed here instead of after an accidental full replay.
        var path = ExistingPathFor(actorId);
        if (path is null)
            return new ValueTask<IEventCursor?>((IEventCursor?)null);

        var stream = OpenRead(path);
        try
        {
            var header = JsonlStreamHeader.ReadAtStart(stream);
            var length = stream.Length;

            // Defense in depth: a snapshot older than the base carries a position for the OLD numbering
            // (and a pre-cut file); its offset is not believed. The version-open scan takes over.
            if (firstVersion <= header.BaseVersion)
            {
                _logger?.Warning(
                    $"Ignoring the byte offset {byteOffset} recorded for aggregate '{actorId:D}' in "
                        + $"'{path}': the snapshot covers version {firstVersion - 1}, at or below the "
                        + $"stream's base version {header.BaseVersion}. Falling back to counting its lines."
                );
                stream.Dispose();
                return new ValueTask<IEventCursor?>((IEventCursor?)null);
            }

            // A position inside the header line is not an event line of the hot slice.
            if (header.Present && byteOffset < header.Length)
            {
                _logger?.Warning(
                    $"Ignoring the byte offset {byteOffset} recorded for aggregate '{actorId:D}' in "
                        + $"'{path}': it points inside the stream header "
                        + $"({header.Length} bytes). Falling back to counting its lines."
                );
                stream.Dispose();
                return new ValueTask<IEventCursor?>((IEventCursor?)null);
            }

            // I2, asked as two questions: is the position inside the file, and is it the first byte of a
            // line? Position 0 needs no evidence — it is the start of the stream by definition.
            if (byteOffset > length || !IsLineStart(stream, byteOffset))
            {
                _logger?.Warning(
                    $"Ignoring the byte offset {byteOffset} recorded for aggregate '{actorId:D}' in "
                        + $"'{path}': "
                        + $"{(byteOffset > length ? "it is past the end of the stream" : "it is not the start of a line")}"
                        + $" (the stream is {length} bytes long). Falling back to counting its lines."
                );
                stream.Dispose();
                return new ValueTask<IEventCursor?>((IEventCursor?)null);
            }

            stream.Position = byteOffset;
            Interlocked.Increment(ref _offsetOpens);

            return new ValueTask<IEventCursor?>(
                (IEventCursor?)
                    new JsonlCursor(
                        stream,
                        // Not measured (see the summary): the caller derives the length from the drain.
                        end: ulong.MaxValue,
                        // ... and therefore no yield budget either: the end of the file is the only bound.
                        capacity: ulong.MaxValue,
                        firstVersion,
                        line => DeserializeLine(line, path),
                        () => ReportTornTail(path)
                    )
            );
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    /// <summary>
    /// True when <paramref name="position"/> is the first byte after a newline (and always true for 0,
    /// the start of the stream). This is the ONLY evidence an offset can be believed on: a position that
    /// is not a line boundary makes the first line read a fragment of another event.
    /// </summary>
    private static bool IsLineStart(FileStream stream, long position)
    {
        if (position <= 0)
            return true;

        stream.Seek(position - 1, SeekOrigin.Begin);
        return stream.ReadByte() == JsonlLines.NewLine;
    }

    /// <inheritdoc/>
    /// <remarks>
    /// NEVER throws for a snapshot it cannot use — a missing file, a bad magic, a truncated header, a
    /// version of 0 and a payload-length mismatch all mean "no snapshot". The event stream is
    /// authoritative, and the only other answer available here is a full replay. The payload is a FRESH
    /// array on every call (the contract permits handing out the stored one; copying means callers need
    /// no ownership rules). The version is NOT validated against the stream: a snapshot newer than the
    /// events is returned unchanged so the runtime's rollback guard can discard it.
    /// </remarks>
    public ValueTask<ActorSnapshot?> LoadSnapshotAsync(Guid actorId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return new ValueTask<ActorSnapshot?>(LoadSnapshotCore(actorId));
    }

    /// <summary>
    /// The lock-free snapshot read shared by <see cref="LoadSnapshotAsync"/> and the cut's precondition
    /// check (<see cref="TryCompactAsync"/> runs inside the per-actor gate, so calling the public loader
    /// there would try to re-enter a gate it already holds).
    /// </summary>
    private ActorSnapshot? LoadSnapshotCore(Guid actorId)
    {
        var path = SnapshotPathFor(actorId);
        if (!File.Exists(path))
            return null;

        byte[] file;
        try
        {
            file = File.ReadAllBytes(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Same answer as an unreadable snapshot: accelerate nothing, replay the stream.
            _logger?.Warning($"Ignoring unreadable snapshot '{path}': {ex.Message}");
            return null;
        }

        if (
            !JsonlSnapshotFile.TryDecode(
                file,
                out var version,
                out var payload,
                out var calibration
            )
        )
            return null;

        var snapshot = new ActorSnapshot(version, payload)
        {
            // The CALIBRATION travels with the snapshot (I6): 0/0 when the header carries none (a legacy
            // snapshot, or a version some other process appended), which is the "scan" answer. Reading
            // it is what lets a rebuild seek instead of counting lines.
            StreamLength = calibration.StreamLength,
            StreamOffset = calibration.StreamOffset,
        };

        if (calibration.UnusableReason is { } unusable)
        {
            // A header that contradicts ITSELF (a position with no covered length, a length with no
            // position, a position past the length it covers) describes nothing a rebuild can act on.
            // The decoder drops the pair; the warning is owed HERE, because a calibration that vanished
            // without a word is the store's one silent failure mode — an operator would have no way to
            // know the accelerator was never even considered.
            _logger?.Warning(
                $"Ignoring the stream calibration recorded by snapshot '{path}' for aggregate "
                    + $"'{actorId:D}': {unusable}. The calibration is unusable, so the rebuild counts "
                    + "the stream's lines instead."
            );
        }
        else if (
            snapshot.StreamOffset > 0
            && !VerifiableOffset(
                actorId,
                snapshot,
                calibration.CoveredPrefixWitness,
                out var problem
            )
        )
        {
            // I2: an offset this store cannot verify is IGNORED, never fatal. The snapshot itself stays
            // usable — its version and payload are the stream's business, not the offset's — so the
            // rebuild takes today's path and reaches today's answer, and the operator gets ONE line
            // saying why the accelerator was not used.
            _logger?.Warning(
                $"Ignoring the byte offset {snapshot.StreamOffset} recorded by snapshot '{path}' for "
                    + $"aggregate '{actorId:D}': {problem}. Rebuilding with a full scan of the stream."
            );
            snapshot = snapshot with { StreamOffset = 0, StreamLength = 0 };
        }

        return snapshot;
    }

    /// <summary>
    /// Can this calibration still be believed of the stream file (I2)? TWO questions, and neither is
    /// enough alone.
    /// <para>
    /// The GEOMETRY — is the position a line start of THIS file, and did the stream SHRINK since — is what
    /// an offset can answer about itself: a truncated stream keeps line boundaries that point into a
    /// shorter history, so the version an offset would derive is a lie.
    /// </para>
    /// <para>
    /// The GEOMETRY IS BLIND to the one shape that matters most: a stream rewritten IN PLACE into a
    /// different history with no fewer bytes, whose position is still a line start. Every geometric test
    /// passes there, the recorded length is not smaller, and a rebuild would derive its version from a
    /// drain of the wrong prefix — a SILENT wrong state, which is the one outcome this store never
    /// allows. <paramref name="coveredPrefixWitness"/> is the answer: the writer's hash of the bytes the
    /// snapshot was taken over, recomputed here over the same two windows.
    /// </para>
    /// <para>
    /// Read-only and cheap: one open, two seeks, and two windows of at most 64 and 4096 bytes. It never
    /// throws for a stream it cannot reach (that is a "no", and the caller's warning names it), and it
    /// never touches the offset's own arithmetic.
    /// </para>
    /// </summary>
    private bool VerifiableOffset(
        Guid actorId,
        ActorSnapshot snapshot,
        ulong coveredPrefixWitness,
        out string problem
    )
    {
        problem = string.Empty;

        // Belt and braces for a HALF calibration: an offset with no covered length cannot be checked for
        // a shrink, so it is not believed. The decoder already refuses such a pair and SAYS SO (the header
        // warning names it), and the rebuild gates on both fields, so this is the last of three layers
        // rather than the only one.
        if (snapshot.StreamLength <= 0 || snapshot.StreamOffset > snapshot.StreamLength)
        {
            problem = "its header carries no stream length to check it against";
            return false;
        }

        var streamPath = VerifiableStreamPathFor(actorId);
        if (streamPath is null || !File.Exists(streamPath))
        {
            problem = "this aggregate has no stream file to check the offset against";
            return false;
        }

        using var stream = OpenRead(streamPath);
        var length = stream.Length;

        try
        {
            var header = JsonlStreamHeader.ReadAtStart(stream);
            if (header.BaseVersion > 0 && snapshot.Version <= header.BaseVersion)
            {
                problem =
                    $"the snapshot covers version {snapshot.Version}, at or below the stream's current "
                    + $"base version {header.BaseVersion} (the stream was compacted after it was written)";
                return false;
            }
        }
        catch (InvalidDataException ex)
        {
            problem = $"the stream header is unreadable ({ex.Message})";
            return false;
        }

        if (snapshot.StreamOffset > length)
        {
            problem = $"the stream is only {length} bytes long";
            return false;
        }

        if (length < snapshot.StreamLength)
        {
            problem =
                $"the stream is shorter ({length} bytes) than the {snapshot.StreamLength} bytes the "
                + "snapshot covers, so it was truncated or rolled back";
            return false;
        }

        // BOTH recorded positions must be line boundaries of THIS file: the offset because the first
        // line read from it would otherwise be a fragment of another event, the covered length because a
        // snapshot that ends inside a line describes a stream no append of this store produced.
        if (!IsLineStart(stream, snapshot.StreamOffset))
        {
            problem = "it is not the start of a line in this stream";
            return false;
        }

        if (!IsLineStart(stream, snapshot.StreamLength))
        {
            problem = "the stream length it records does not end a line of this stream";
            return false;
        }

        // ... and the PREFIX the snapshot was taken over must still be the one on disk. This is the only
        // check that can see a history rewritten in place, and it is asked LAST: a refusal above is more
        // specific, and a mismatched witness on a file that also fails geometry would hide the geometry.
        if (coveredPrefixWitness == 0)
        {
            problem =
                "it carries no witness of the bytes it was taken over, so they cannot be checked "
                + "against this stream's";
            return false;
        }

        if (CoveredPrefixWitness(streamPath, snapshot.StreamOffset) != coveredPrefixWitness)
        {
            problem =
                "the covered prefix of the stream does not match the one the snapshot was taken over";
            return false;
        }

        return true;
    }

    /// <summary>
    /// The bytes a position was VERIFIED against, hashed: two bounded windows, never the whole prefix.
    /// <para>
    /// The first <see cref="HeadWindowBytes"/> bytes of the stream and the <see cref="TailWindowBytes"/>
    /// bytes immediately BEFORE <paramref name="offset"/>, XORed together. Both are computed RELATIVE TO
    /// THE OFFSET, which is what lets one witness survive appends: events added after the position change
    /// neither window, so a fast-path snapshot keeps working as its tail grows. A rewrite of the covered
    /// prefix changes at least one of them (the head, the bytes just before the boundary, or both), which
    /// is exactly the case a geometric test cannot see.
    /// </para>
    /// <para>
    /// O(1) by construction — 64 + 4096 bytes read through two small positional reads — and it is a
    /// WITNESS, not a checksum of the history: it is deliberately not a proof, only a bound on the ways a
    /// stream can be rewritten under a snapshot without being noticed. <c>0</c> means "could not be
    /// measured" and is never a claim about content.
    /// </para>
    /// </summary>
    private static ulong CoveredPrefixWitness(string streamPath, long offset)
    {
        if (offset <= 0)
            return 0;

        var headLength = (int)Math.Min(HeadWindowBytes, offset);
        var tailLength = (int)Math.Min(TailWindowBytes, offset);
        var head = new byte[headLength];
        var tail = new byte[tailLength];

        try
        {
            // A HANDLE of its own, not the caller's buffered stream: two positional reads must not
            // disturb (or be disturbed by) the seek a verification is in the middle of.
            using var handle = File.OpenHandle(
                streamPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.ReadWrite
            );
            if (
                !TryReadExactly(handle, 0, head)
                || !TryReadExactly(handle, offset - tailLength, tail)
            )
                return 0;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Unreadable prefix: "cannot be measured", never an exception. On the write side that means
            // no calibration is attached at all; on the read side it means the offset is not believed.
            return 0;
        }

        var witness = Fnv1a64(head) ^ Fnv1a64(tail);

        // 0 is the format's "unknown". A real measurement landing exactly there is one chance in 2^64
        // and costs a line scan, so it is not worth a second hash — but it must never be written, or a
        // rebuild would read it as "unwitnessed" and refuse a calibration that is perfectly good.
        return witness == 0 ? 1UL : witness;
    }

    /// <summary>Fill <paramref name="destination"/> from <paramref name="position"/>, or fail if the file ends first.</summary>
    private static bool TryReadExactly(SafeFileHandle handle, long position, Span<byte> destination)
    {
        var read = 0;
        while (read < destination.Length)
        {
            var chunk = RandomAccess.Read(handle, destination[read..], position + read);
            if (chunk <= 0)
                return false;

            read += chunk;
        }

        return true;
    }

    /// <summary>FNV-1a, 64-bit: the smallest stable content hash a header can carry (no seed, no table).</summary>
    private static ulong Fnv1a64(ReadOnlySpan<byte> bytes)
    {
        var hash = 14695981039346656037UL;
        foreach (var value in bytes)
        {
            hash ^= value;
            hash *= 1099511628211UL;
        }

        return hash;
    }

    /// <summary>
    /// The stream path a calibration can be checked against, resolved WITHOUT the read path's
    /// diagnostics: verifying a snapshot must not turn a misconfigured or unreadable root into a
    /// <see cref="LoadSnapshotAsync"/> failure, because that member answers "no snapshot" for everything
    /// it cannot use. A <see cref="FileNameFormat.TypePrefix"/> miss answers null — "the name is not
    /// known yet" — and the offset is then simply not believed; the STREAM read that follows diagnoses
    /// the directory as loudly as it always has.
    /// </summary>
    private string? VerifiableStreamPathFor(Guid actorId)
    {
        if (_options.FileNameFormat != FileNameFormat.TypePrefix)
            return IdOnlyPathFor(actorId);

        try
        {
            return ReadingPathFor(actorId);
        }
        catch (Exception ex)
            when (ex is IOException or UnauthorizedAccessException or InvalidOperationException)
        {
            return null;
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// The payload is COPIED before this <see cref="ValueTask"/> completes: a producer is allowed to
    /// serialize into a buffer it reuses, and keeping the reference would let the next snapshot rewrite
    /// the file this one just wrote.
    /// </remarks>
    public async ValueTask SaveSnapshotAsync(
        Guid actorId,
        ActorSnapshot snapshot,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        ct.ThrowIfCancellationRequested();

        // The per-actor gate serializes a snapshot save with a cut (its precondition), an append, an
        // archive/restore and another snapshot save: without it a cut validating snapshot V could be
        // queued behind a save overwriting it with V2 between the check and the segment write.
        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            SaveSnapshotCore(actorId, snapshot);
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    private void SaveSnapshotCore(Guid actorId, ActorSnapshot snapshot)
    {
        // THE CALIBRATION IS ATTACHED, NEVER COMPUTED (I6): the position the append path recorded for
        // THIS version, and only for this version. A fresh process, a restored store or a snapshot of a
        // version this instance never appended has nothing to attach and writes 0 = "unknown" — the
        // rebuild then scans, which is today's cost and today's answer. File.Length is not consulted:
        // between the append's flush and this call another append may have moved the end of the file,
        // and the header would then describe a longer stream than the snapshot covers.
        var calibration =
            _tailOffsets.TryGetValue(actorId, out var tail) && tail.Version == snapshot.Version
                ? CaptureCalibration(actorId, tail.Offset)
                : SnapshotCalibration.Unknown;

        // A SNAPSHOT WITHOUT CALIBRATION IS SILENT ON THE REBUILD SIDE, so it says so here instead. The
        // write still succeeds (a snapshot is an accelerator: losing the acceleration is not a failure), but
        // an operator who writes snapshots through a store that did not append those events — a second
        // instance, a restored store, a sealer of its own — would otherwise never learn that every rebuild
        // of this aggregate keeps counting lines. One line per such write, guarded like every other sink
        // call: a broken logger must not turn a durable snapshot into a failed one.
        if (calibration.StreamOffset == 0 && snapshot.Payload.Length > 0)
        {
            try
            {
                _logger?.Info(
                    $"Snapshot for aggregate '{actorId:D}' v{snapshot.Version} was written WITHOUT "
                        + "calibration: this store did not append that version, so a rebuild will count "
                        + "the stream's lines instead of seeking to the snapshot. Write snapshots through "
                        + "the store instance that appended the events."
                );
            }
            catch (Exception)
            {
                // silent: a log sink's failure must not fail a snapshot write.
            }
        }

        // ONE section: the payload is the same bytes, and the segmented layout gives it a directory
        // a reader can look up without reading the payload (kind 0 is what an old snapshot also reads
        // back as — see ActorSnapshotHeader.LegacySectionKind).
        var bytes = JsonlSnapshotFile.EncodeSegmented(
            snapshot.Version,
            [new ActorSnapshotSection(ActorSnapshotHeader.LegacySectionKind, snapshot.Payload)],
            calibration
        );
        JsonlSnapshotFile.WriteAtomic(SnapshotPathFor(actorId), bytes);
    }

    /// <inheritdoc/>
    /// <remarks>
    /// The payload is the sections concatenated in order — the same bytes <see cref="SaveSnapshotAsync(Guid, ActorSnapshot, CancellationToken)"/>
    /// would write — and the sections are COPIED into the encoded file before this returns.
    /// </remarks>
    public async ValueTask SaveSnapshotAsync(
        Guid actorId,
        ActorSnapshotSections snapshot,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        ArgumentNullException.ThrowIfNull(snapshot.Sections);
        ct.ThrowIfCancellationRequested();

        foreach (var section in snapshot.Sections)
            ArgumentNullException.ThrowIfNull(section);

        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            SaveSnapshotSectionsCore(actorId, snapshot);
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    private void SaveSnapshotSectionsCore(Guid actorId, ActorSnapshotSections snapshot)
    {
        // Same calibration rule as the single-payload save: only a position THIS store's append path
        // recorded for THIS version is attached; anything else is 0 = "unknown", and the rebuild scans.
        var calibration =
            _tailOffsets.TryGetValue(actorId, out var tail) && tail.Version == snapshot.Version
                ? CaptureCalibration(actorId, tail.Offset)
                : SnapshotCalibration.Unknown;

        var payloadBytes = 0L;
        foreach (var section in snapshot.Sections)
            payloadBytes += section.Payload.Length;

        if (calibration.StreamOffset == 0 && payloadBytes > 0)
        {
            try
            {
                _logger?.Info(
                    $"Snapshot for aggregate '{actorId:D}' v{snapshot.Version} was written WITHOUT "
                        + "calibration: this store did not append that version, so a rebuild will count "
                        + "the stream's lines instead of seeking to the snapshot. Write snapshots through "
                        + "the store instance that appended the events."
                );
            }
            catch (Exception)
            {
                // silent: a log sink's failure must not fail a snapshot write.
            }
        }

        var bytes = JsonlSnapshotFile.EncodeSegmented(
            snapshot.Version,
            snapshot.Sections,
            calibration
        );
        JsonlSnapshotFile.WriteAtomic(SnapshotPathFor(actorId), bytes);
    }

    /// <inheritdoc/>
    public async ValueTask<ActorSnapshotHeader?> LoadSnapshotHeaderAsync(
        Guid actorId,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        var path = SnapshotPathFor(actorId);
        if (!File.Exists(path))
            return null;

        try
        {
            await using var stream = OpenSnapshotRead(path);
            var header = ReadSnapshotHeader(stream);
            return header;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger?.Warning($"Ignoring unreadable snapshot '{path}': {ex.Message}");
            return null;
        }
    }

    /// <inheritdoc/>
    public async ValueTask<byte[]?> LoadSnapshotSectionAsync(
        Guid actorId,
        int kind,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        var path = SnapshotPathFor(actorId);
        if (!File.Exists(path))
            return null;

        try
        {
            await using var stream = OpenSnapshotRead(path);
            var header = ReadSnapshotHeader(stream);
            if (header is null)
                return null;

            var total = 0L;
            var found = false;
            foreach (var section in header.Sections)
            {
                if (section.Kind == kind)
                {
                    total += section.Length;
                    found = true;
                }
            }

            // No entry of that kind is "no such section" (null) — distinct from a section that exists
            // and is legitimately empty (an empty array).
            if (!found)
                return null;

            var result = new byte[total];
            var at = 0;
            foreach (var section in header.Sections)
            {
                if (section.Kind != kind)
                    continue;

                ReadExactly(stream, section.Offset, result.AsSpan(at, (int)section.Length));
                at += (int)section.Length;
            }

            return result;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger?.Warning($"Ignoring unreadable snapshot section '{path}': {ex.Message}");
            return null;
        }
    }

    /// <inheritdoc/>
    public async ValueTask<byte[]?> LoadSnapshotChunkAsync(
        Guid actorId,
        int kind,
        int chunkIndex,
        CancellationToken ct = default
    )
    {
        ct.ThrowIfCancellationRequested();

        if (chunkIndex < 0)
            return null;

        var path = SnapshotPathFor(actorId);
        if (!File.Exists(path))
            return null;

        try
        {
            await using var stream = OpenSnapshotRead(path);
            var header = ReadSnapshotHeader(stream);
            if (header is null)
                return null;

            var seen = 0;
            foreach (var section in header.Sections)
            {
                if (section.Kind != kind)
                    continue;

                if (seen++ != chunkIndex)
                    continue;

                var chunk = new byte[section.Length];
                ReadExactly(stream, section.Offset, chunk);
                return chunk;
            }

            return null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger?.Warning($"Ignoring unreadable snapshot chunk '{path}': {ex.Message}");
            return null;
        }
    }

    private static FileStream OpenSnapshotRead(string path) =>
        new(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 4096, FileOptions.None);

    /// <summary>Read <paramref name="destination"/>.Length bytes at <paramref name="offset"/>.</summary>
    private static void ReadExactly(FileStream stream, long offset, Span<byte> destination)
    {
        stream.Position = offset;
        var read = 0;
        while (read < destination.Length)
        {
            var chunk = stream.Read(destination[read..]);
            if (chunk <= 0)
                throw new IOException(
                    "The snapshot file ended before its directory said it would."
                );
            read += chunk;
        }
    }

    /// <summary>
    /// Read the header and directory of the snapshot file <paramref name="stream"/> points at, or
    /// <see langword="null"/> when the bytes do not describe a snapshot this store can act on.
    /// <para>
    /// Only the header and the directory are read — never the payload: a segmented file's directory
    /// is a few dozen bytes per section, and a LEGACY single-payload file reports its payload as one
    /// entry of <see cref="ActorSnapshotHeader.LegacySectionKind"/> without reading those bytes either.
    /// </para>
    /// </summary>
    private static ActorSnapshotHeader? ReadSnapshotHeader(FileStream stream)
    {
        var fileLength = stream.Length;
        if (fileLength < 4)
            return null;

        var head = new byte[Math.Min(fileLength, JsonlSnapshotFile.SegmentedHeaderBytes)];
        ReadExactly(stream, 0, head);

        // The SEGMENTED layout: header, directory, chunks. Read the directory (and only it) next.
        if (head.AsSpan(0, 4).SequenceEqual(JsonlSnapshotFile.SegmentedMagic))
        {
            if (fileLength < JsonlSnapshotFile.SegmentedHeaderBytes)
                return null;

            var count = BinaryPrimitives.ReadUInt32LittleEndian(head.AsSpan(12, 4));
            var room = fileLength - JsonlSnapshotFile.SegmentedHeaderBytes;
            if (count > room / JsonlSnapshotFile.DirectoryEntryBytes)
                return null;

            var directoryBytes = (long)count * JsonlSnapshotFile.DirectoryEntryBytes;
            var prefix = new byte[JsonlSnapshotFile.SegmentedHeaderBytes + directoryBytes];
            head.CopyTo(prefix, 0);
            if (directoryBytes > 0)
                ReadExactly(
                    stream,
                    JsonlSnapshotFile.SegmentedHeaderBytes,
                    prefix.AsSpan(JsonlSnapshotFile.SegmentedHeaderBytes)
                );

            if (
                !JsonlSnapshotFile.TryDecodeSegmentedIndex(
                    prefix,
                    fileLength,
                    out var version,
                    out var sections,
                    out var calibration
                )
            )
                return null;

            var infos = new ActorSnapshotSectionInfo[sections.Length];
            for (var i = 0; i < sections.Length; i++)
                infos[i] = new ActorSnapshotSectionInfo(
                    sections[i].Kind,
                    sections[i].Offset,
                    sections[i].Length
                );

            return new ActorSnapshotHeader(
                version,
                calibration.StreamOffset,
                calibration.StreamLength,
                infos
            );
        }

        // A LEGACY single-payload file: one section of the payload, no directory on disk.
        if (
            !JsonlSnapshotFile.TryDecodeLegacyIndex(
                head,
                fileLength,
                out var legacyVersion,
                out var payloadOffset,
                out var payloadLength,
                out var legacyCalibration
            )
        )
            return null;

        return new ActorSnapshotHeader(
            legacyVersion,
            legacyCalibration.StreamOffset,
            legacyCalibration.StreamLength,
            [
                new ActorSnapshotSectionInfo(
                    ActorSnapshotHeader.LegacySectionKind,
                    payloadOffset,
                    payloadLength
                ),
            ]
        );
    }

    /// <summary>
    /// The calibration a snapshot of <paramref name="offset"/> may carry: the position, the covered length
    /// (they are the same number — the snapshot is written after the append that reached its version) and
    /// the WITNESS of the bytes before it.
    /// <para>
    /// No witness, no calibration. A position this store cannot measure the prefix of is one every later
    /// rebuild would have to refuse — with a warning of its own, on a path nobody is watching — so it is
    /// not written in the first place: the header says "unknown" and the rebuild scans, silently and
    /// correctly. A snapshot is never failed because its accelerator could not be measured.
    /// </para>
    /// </summary>
    /// <summary>
    /// The stream file a calibration for <paramref name="actorId"/> is MEASURED against at snapshot time,
    /// resolved without the read path's diagnostics and without its directory pass.
    /// <para>
    /// A snapshot write is not a read: it must not owe the rival-prefix warning (the next read says its
    /// piece) and it must not turn a miss into a scan — the position it is attaching came from an append
    /// that resolved this id a moment ago, so a cold map here means "another process wrote this stream",
    /// which is answered by writing no calibration rather than by guessing a name. Null is that answer.
    /// </para>
    /// </summary>
    private string? WitnessableStreamPathFor(Guid actorId)
    {
        if (_options.FileNameFormat != FileNameFormat.TypePrefix)
            return IdOnlyPathFor(actorId);

        return _typeById.TryGetValue(actorId, out var type) ? PrefixedPathFor(actorId, type) : null;
    }

    private SnapshotCalibration CaptureCalibration(Guid actorId, long offset)
    {
        if (offset <= 0)
            return SnapshotCalibration.Unknown;

        var streamPath = WitnessableStreamPathFor(actorId);
        if (streamPath is null)
            return SnapshotCalibration.Unknown;

        var witness = CoveredPrefixWitness(streamPath, offset);
        return witness == 0
            ? SnapshotCalibration.Unknown
            : new SnapshotCalibration(offset, offset, witness, null);
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Under <see cref="FileNameFormat.IdOnly"/> the type is not in the name, so every stream is OPENED
    /// once to read its first event. Under <see cref="FileNameFormat.TypePrefix"/> the type IS the name:
    /// the ids come from <c>JsonlNames.Classify</c> alone, so the enumeration opens NOTHING.
    /// <para>
    /// One deviation follows from that, and it is deliberate: a stream whose first LINE is corrupt is
    /// enumerated under TypePrefix (its name is a valid stream name) and not under IdOnly (which has no
    /// other way to learn the type). The runtime peeks every id it is given, so recovery still filters
    /// it out.
    /// </para>
    /// <para>
    /// The result is a SNAPSHOT of the moment it was taken: a stream created afterwards is missing from
    /// it, and a stream deleted afterwards may still be in it (the classification pass reads the length
    /// from directory metadata and never opens the files). Callers that must act on a current view read
    /// again, per aggregate, through <see cref="LoadAsync"/> or <see cref="GetVersionAsync"/>.
    /// </para>
    /// <para>
    /// This member owns the loudest case of the store's exception surface: a directory that is ENTIRELY
    /// in the other naming format raises <see cref="InvalidOperationException"/> naming both layouts and
    /// both counts, because enumerating it would report an empty system instead of a misconfigured one.
    /// So does the directory of a <see cref="FileNameFormat.TypePrefix"/> store whose construction
    /// already refused it, and so does the lazy pass a first absent stream triggers. An unreadable root
    /// raises <see cref="IOException"/>. A ZERO-LENGTH file of the other layout is a leftover, not a
    /// history, and does not make a directory misconfigured. The remedy is in the message: migrate the
    /// directory, move the files that do not belong to this store out of it, or set
    /// <see cref="JsonlEventStoreOptions.FileNameFormat"/> to the layout the directory was written with.
    /// </para>
    /// </remarks>
    public async ValueTask<IReadOnlyList<Guid>> ListAggregateIdsAsync(string firstEventType)
    {
        ArgumentNullException.ThrowIfNull(firstEventType);

        var result = new List<Guid>();
        if (!Directory.Exists(_root))
        {
            // A missing root is an empty store. A root that exists as a FILE is not — it is the same
            // misconfiguration <c>ScanRoot</c> raises, so an enumeration answers the same way the first
            // lazy pass would instead of reporting "no aggregates yet".
            if (File.Exists(_root))
                throw RootIsAFile(_root);

            return result;
        }

        if (_options.FileNameFormat == FileNameFormat.TypePrefix)
            return ListTypePrefixedIds(firstEventType);

        // The IdOnly pass CLASSIFIES every entry before it reads any: the ids still come from the first
        // EVENT (this name carries no type), but the pass itself is what reports a name in the other
        // layout, a foreign entry and — when there is nothing else — a whole-directory
        // misconfiguration.
        // No query type is handed to the pass: under IdOnly the NAME carries no type, so there is no
        // "configured, another type" bucket to compute — the first EVENT decides, below.
        foreach (var entry in ScanRoot())
        {
            // A zero-length file is not a stream: rev 5 lets a failed append leave one.
            if (entry.File.Length == 0)
                continue;

            // Here the type lives in the CONTENT, so reading is the only way to classify the aggregate
            // — and a corrupt first line yields no id. Enumeration never aborts boot, never guesses.
            //
            // The pass HANDS US the entry, so the path it names is already in hand: re-deriving it from
            // the id and re-stating the file's existence would be a second string trio and a second
            // stat per stream, for an answer this loop is holding. The shortcut is taken only for the
            // CANONICAL spelling — so the path string it builds is byte-identical to the one the id
            // would build, and every other spelling (a hex-case variant, which the name grammar
            // accepts) falls back to the full derivation, exactly as before.
            // The stream KIND comes from the header when the stream is compacted (zero event parsing),
            // and falls back to the first event's type name for an uncompacted stream.
            var kind = IsCanonicalIdOnlyName(entry.Id, entry.File.Name)
                ? await StreamKindAtAsync(Path.Combine(_root, entry.File.Name))
                    .ConfigureAwait(false)
                : await StreamKindAtAsync(IdOnlyPathFor(entry.Id)).ConfigureAwait(false);
            if (kind is not null && kind == firstEventType)
                result.Add(entry.Id);
        }

        return result;
    }

    /// <summary>
    /// The <see cref="FileNameFormat.TypePrefix"/> enumeration: classify every DIRECTORY ENTRY and keep
    /// the ones whose name is <c>&lt;firstEventType&gt;-&lt;id:D&gt;</c>. No file is opened — the length
    /// that separates a stream from a zero-length leftover comes from the directory metadata.
    /// </summary>
    private List<Guid> ListTypePrefixedIds(string firstEventType)
    {
        var result = new List<Guid>();

        foreach (var entry in ScanRoot(firstEventType))
        {
            // A zero-length file is not a stream — rev 5 lets a failed append leave one, and IdOnly
            // skips it too.
            if (entry.File.Length == 0)
                continue;

            // The names are in hand, so the resolution map is completed for free — for EVERY id the
            // pass sees, other types included: one pass amortizes across all of them.
            LearnPrefix(entry.Id, entry.Type);

            // A stream of ANOTHER type is the configured format, but not this query's answer: no
            // count, no log, no id.
            if (entry.Kind != StreamNameKind.ConfiguredMatch)
                continue;

            result.Add(entry.Id);
        }

        return result;
    }

    // ═══════════════════════════════════════════════════════════
    // Archive capability (IArchivedStreamStore)
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    public ValueTask<bool> IsArchivedAsync(Guid actorId) => new(FindColdPath(actorId) is not null);

    /// <inheritdoc/>
    /// <remarks>
    /// The move is taken under the SAME per-actor gate an append uses, so archive and append for one id
    /// serialize instead of racing. A stream file keeps its name when it moves (the cold root has the
    /// same <see cref="FileNameFormat"/> layout), and its snapshot sidecar moves with it
    /// (<c>&lt;archiveRoot&gt;-snapshots</c>). Two halves of one history — a hot and a cold stream for
    /// the same id, or both snapshots — are refused BEFORE anything moves, so neither is ever lost.
    /// A snapshot that cannot follow puts the stream back: the halves are never split.
    /// </remarks>
    public async ValueTask<ArchiveOutcome> TryArchiveAsync(Guid actorId)
    {
        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync().ConfigureAwait(false);
        try
        {
            var hot = ExistingPathFor(actorId);
            var cold = FindColdPath(actorId);

            if (hot is not null && cold is not null)
                throw Conflict(actorId, hot, cold);

            if (hot is null)
                return cold is null ? ArchiveOutcome.NotFound : ArchiveOutcome.AlreadyArchived;

            var coldPath = Path.Combine(_archiveRoot, Path.GetFileName(hot));
            if (File.Exists(coldPath))
                throw Conflict(actorId, hot, coldPath);

            var hotSnapshot = SnapshotPathFor(actorId);
            var coldSnapshot = ColdSnapshotPathFor(actorId);
            if (File.Exists(hotSnapshot) && File.Exists(coldSnapshot))
                throw SnapshotConflict(actorId, hotSnapshot, coldSnapshot);

            Directory.CreateDirectory(_archiveRoot);
            File.Move(hot, coldPath);
            try
            {
                if (File.Exists(hotSnapshot))
                {
                    Directory.CreateDirectory(_archiveSnapshotRoot);
                    File.Move(hotSnapshot, coldSnapshot);
                }
            }
            catch
            {
                // Never split the halves: put the stream back when its sidecar could not follow.
                try
                {
                    File.Move(coldPath, hot);
                }
                catch
                {
                    // best effort rollback; the original failure is the one to report
                }
                throw;
            }

            // The hot half is gone: every cache that remembered it describes a path that no longer
            // exists (type map, remembered miss, tail mark, snapshot calibration, lazy scan).
            ForgetActorCaches(actorId);
            TryDeleteMark(actorId);
            entry.Invalidate();
            return ArchiveOutcome.Archived;
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Restores under the same per-actor gate: the cold stream and its snapshot move back to the hot
    /// root unchanged, no event is replayed or re-serialized, and the caches that remembered the
    /// stream as absent are dropped so the very next read sees it (IdOnly's lazy pass, the TypePrefix
    /// map and negative cache, the tail mark and snapshot calibration). A hot half already present is
    /// refused before anything moves.
    /// </remarks>
    public async ValueTask<bool> TryRestoreAsync(Guid actorId)
    {
        var entry = _locks.Acquire(actorId);
        await entry.Gate.WaitAsync().ConfigureAwait(false);
        try
        {
            var cold = FindColdPath(actorId);
            if (cold is null)
                return false;

            var hot = ExistingPathFor(actorId);
            if (hot is not null)
                throw Conflict(actorId, hot, cold);

            var hotPath = Path.Combine(_root, Path.GetFileName(cold));
            ThrowIfOccupiedByDirectory(hotPath);

            var coldSnapshot = ColdSnapshotPathFor(actorId);
            var hotSnapshot = SnapshotPathFor(actorId);
            if (File.Exists(coldSnapshot) && File.Exists(hotSnapshot))
                throw SnapshotConflict(actorId, hotSnapshot, coldSnapshot);

            Directory.CreateDirectory(_root);
            File.Move(cold, hotPath);
            try
            {
                if (File.Exists(coldSnapshot))
                {
                    Directory.CreateDirectory(_snapshotRoot);
                    File.Move(coldSnapshot, hotSnapshot);
                }
            }
            catch
            {
                try
                {
                    File.Move(hotPath, cold);
                }
                catch
                {
                    // best effort rollback; the original failure is the one to report
                }
                throw;
            }

            ForgetActorCaches(actorId);

            // A TypePrefix stream's restored name already carries its prefix: learn it so the next
            // read resolves without paying a directory pass. An IdOnly name carries none (the id is
            // the whole stem) and needs no map entry.
            if (TryParseStreamName(hotPath, out var type, out _) && type.Length > 0)
                LearnPrefix(actorId, type);

            entry.Invalidate();
            return true;
        }
        finally
        {
            entry.Gate.Release();
            _locks.Release(entry);
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// One pass over the cold root, classifying BOTH naming layouts (an old sidecar cold root can hold
    /// either), deduplicated by id so a stream present under both names is still one archive entry. A
    /// TypePrefix name already carries the stream kind (its prefix IS the first event's type); an
    /// IdOnly name carries only the id, so its first event is peeked — the same answer
    /// <see cref="ListAggregateIdsAsync(string)"/> derives from a first event.
    /// </remarks>
    public async ValueTask<IReadOnlyList<Guid>> ListArchivedAsync(string? streamKind = null)
    {
        var result = new List<Guid>();
        if (!Directory.Exists(_archiveRoot))
            return result;

        var byId = new Dictionary<Guid, (string Type, string Path)>();
        foreach (
            var file in new DirectoryInfo(_archiveRoot)
                .EnumerateFiles()
                .OrderBy(static f => f.Name, StringComparer.Ordinal)
        )
        {
            // A zero-length file is a failed-append leftover, not a stream — same rule as the hot scan.
            if (file.Length == 0)
                continue;
            if (!TryParseStreamName(file.FullName, out var type, out var id))
                continue;
            byId.TryAdd(id, (type, file.FullName));
        }

        if (streamKind is null)
        {
            result.AddRange(byId.Keys);
            return result;
        }

        foreach (var (id, entry) in byId)
        {
            if (entry.Type.Length > 0)
            {
                if (string.Equals(entry.Type, streamKind, StringComparison.Ordinal))
                    result.Add(id);
                continue;
            }

            // A compacted archived stream carries its logical kind in the cold header; an old cold
            // stream falls back to its first event's type name.
            var kind = await StreamKindAtAsync(entry.Path).ConfigureAwait(false);
            if (kind is not null && string.Equals(kind, streamKind, StringComparison.Ordinal))
                result.Add(id);
        }

        return result;
    }

    /// <summary>The cold path of <paramref name="actorId"/>'s stream across BOTH naming layouts, or null.</summary>
    private string? FindColdPath(Guid actorId)
    {
        if (!Directory.Exists(_archiveRoot))
            return null;

        var bare = Path.Combine(_archiveRoot, actorId.ToString("D") + StreamSuffix);
        if (File.Exists(bare))
            return bare;

        var suffix = "-" + actorId.ToString("D") + StreamSuffix;
        foreach (
            var file in new DirectoryInfo(_archiveRoot)
                .EnumerateFiles("*" + suffix)
                .OrderBy(static f => f.Name, StringComparer.Ordinal)
        )
        {
            if (
                TryParseStreamName(file.FullName, out var type, out var id)
                && type.Length > 0
                && id == actorId
            )
                return file.FullName;
        }

        return null;
    }

    private static bool TryParseStreamName(string path, out string type, out Guid id)
    {
        type = string.Empty;
        id = Guid.Empty;

        var name = Path.GetFileName(path);
        if (!name.EndsWith(StreamSuffix, StringComparison.Ordinal))
            return false;

        var stem = name[..^StreamSuffix.Length];
        if (JsonlNames.TrySplitTypePrefix(stem, out var prefix, out var prefixedId))
        {
            type = prefix;
            id = prefixedId;
            return true;
        }

        if (!JsonlNames.TryParseIdOnly(stem, out var bareId))
            return false;

        id = bareId;
        return true;
    }

    private string ColdSnapshotPathFor(Guid actorId) =>
        Path.Combine(_archiveSnapshotRoot, actorId.ToString("D") + SnapshotSuffix);

    /// <summary>
    /// Forget every in-memory fact about <paramref name="actorId"/> that a move falsified. A move
    /// changes what the HOT directory holds, so the IdOnly lazy pass, the TypePrefix type map and
    /// negative cache, the tail offsets and buffered tail marks all have to be re-learned.
    /// </summary>
    private void ForgetActorCaches(Guid actorId)
    {
        _missingTypes.TryRemove(actorId, out _);
        _typeById.TryRemove(actorId, out _);
        _conflictingPrefixes.TryRemove(actorId, out _);
        _tailOffsets.TryRemove(actorId, out _);
        _markBuckets.TryRemove(actorId, out _);
        lock (_lazyScanGate)
        {
            _lazyScanFailure = null;
            Volatile.Write(ref _lazyScanState, LazyScanNotRun);
        }
    }

    private void TryDeleteMark(Guid actorId)
    {
        try
        {
            var path = MarkPathFor(actorId);
            if (File.Exists(path))
                File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // A mark is an accelerator: a stale one is refused by its own witness check anyway.
            _logger?.Warning($"Could not delete the tail mark for '{actorId:D}': {ex.Message}");
        }
    }

    private InvalidOperationException ArchivedRefusal(Guid actorId, string coldPath) =>
        new(
            $"Aggregate '{actorId:D}' is ARCHIVED at '{coldPath}': an archived stream is closed to appends. "
                + "Restore it first, then append."
        );

    private InvalidOperationException Conflict(Guid actorId, string hot, string cold) =>
        new(
            $"Aggregate '{actorId:D}' has BOTH a hot stream ('{hot}') and an archived stream ('{cold}'): "
                + "the two halves of one history are never merged, so nothing was moved. Reconcile the two "
                + "files by hand, then retry."
        );

    private InvalidOperationException SnapshotConflict(Guid actorId, string hot, string cold) =>
        new(
            $"Aggregate '{actorId:D}' has BOTH a hot snapshot ('{hot}') and an archived snapshot ('{cold}'): "
                + "two snapshots for one history are never merged, so nothing was moved. Reconcile them by "
                + "hand, then retry."
        );

    // ── Internals ───────────────────────────────────────────────────────────────────────────────

    // ═══════════════════════════════════════════════════════════
    // Cheap TAIL / RANGE reads (IEventLogTailReader)
    // ═══════════════════════════════════════════════════════════

    /// <inheritdoc/>
    /// <remarks>
    /// The stream length is taken from a verified TAIL MARK when one exists (a bounded count of the lines
    /// after the mark), otherwise from the usual byte scan. The events are found by walking the file from
    /// its END — the cost follows the lines after the requested ones, not the bytes before them.
    /// </remarks>
    public async ValueTask<EventLogTail?> ReadTailAsync(
        Guid actorId,
        int maxEvents,
        CancellationToken ct = default
    )
    {
        if (maxEvents <= 0)
            throw new ArgumentOutOfRangeException(
                nameof(maxEvents),
                maxEvents,
                "maxEvents must be positive."
            );

        ct.ThrowIfCancellationRequested();

        var path = ExistingPathFor(actorId);
        if (path is null)
            return null;

        await using var stream = OpenRead(path);
        var header = JsonlStreamHeader.ReadAtStart(stream);
        var end = StreamEnd(stream, path, actorId);
        if (end == header.BaseVersion)
            return new EventLogTail(end, []);

        // HOT SLICE ONLY, ABSOLUTE end: take the last maxEvents of the hot slice (versions
        // Base+1..End). An archived version is never reached from this port.
        var hotCount = end - header.BaseVersion;
        var take = Math.Min((ulong)maxEvents, hotCount);
        var first = end - take + 1;
        var offset =
            first <= header.BaseVersion + 1
                ? header.Length
                : JsonlReverseScan.FindVersionStart(
                    stream,
                    stream.Length,
                    end,
                    first,
                    header.Length
                );

        stream.Position = offset;
        var events = await ReadEventsAtAsync(stream, path, first, take, ct).ConfigureAwait(false);
        return new EventLogTail(end, events);
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Finding where <paramref name="fromVersion"/> starts is the one cost this can still be asked to
    /// pay: a version near the END is reached by the backward walk, a version near the START by the
    /// existing forward byte scan (no JSON validation either way) — whichever side is closer. The range
    /// itself is then deserialized straight from that offset.
    /// </remarks>
    public async ValueTask<EventLogRange?> ReadRangeAsync(
        Guid actorId,
        ulong fromVersion,
        ulong toVersion,
        CancellationToken ct = default
    )
    {
        if (fromVersion == 0)
            throw new ArgumentOutOfRangeException(
                nameof(fromVersion),
                fromVersion,
                "fromVersion is 1-based."
            );

        ct.ThrowIfCancellationRequested();

        var path = ExistingPathFor(actorId);
        if (path is null)
            return null;

        await using var stream = OpenRead(path);
        var header = JsonlStreamHeader.ReadAtStart(stream);
        var end = StreamEnd(stream, path, actorId);

        // Absolute range clamped to the HOT slice: versions at/below the base are archived and answer
        // an EMPTY list (never an error); a range fully inside the archive is empty for the same reason.
        var low = Math.Max(fromVersion, header.BaseVersion + 1);
        var last = Math.Min(toVersion, end);
        if (toVersion < fromVersion || low > end || last < low)
            return new EventLogRange(end, []);

        var count = last - low + 1;
        var offset =
            low <= header.BaseVersion + 1 ? header.Length
            : end - low <= low - header.BaseVersion
                ? JsonlReverseScan.FindVersionStart(stream, stream.Length, end, low, header.Length)
            : ForwardStart(stream, low, header);

        stream.Position = offset;
        var events = await ReadEventsAtAsync(stream, path, low, count, ct).ConfigureAwait(false);
        return new EventLogRange(end, events);
    }

    /// <summary>The byte offset at which <paramref name="fromVersion"/> starts by a forward byte scan.</summary>
    private static long ForwardStart(FileStream stream, ulong fromVersion, StreamHeader header)
    {
        stream.Position = header.Length;
        return JsonlLines.Scan(stream, fromVersion - header.BaseVersion, header.Length).Offset;
    }

    /// <summary>
    /// Read <paramref name="count"/> events starting at <paramref name="firstVersion"/>, from wherever
    /// <paramref name="stream"/> currently sits — the SAME line reader an offset cursor uses, bounded by
    /// the count rather than by the end of the file.
    /// </summary>
    private async ValueTask<List<IEvent>> ReadEventsAtAsync(
        FileStream stream,
        string path,
        ulong firstVersion,
        ulong count,
        CancellationToken ct
    )
    {
        var events = new List<IEvent>((int)Math.Min(count, 1024));
        if (count == 0)
            return events;

        var cursor = new JsonlCursor(
            stream,
            ulong.MaxValue,
            count,
            firstVersion,
            line => DeserializeLine(line, path),
            () => ReportTornTail(path)
        );
        while (await cursor.MoveNextAsync(ct).ConfigureAwait(false))
            events.Add(cursor.Current);

        return events;
    }

    /// <summary>
    /// The stream's event count (<c>End</c>), from a verified TAIL MARK when one exists, otherwise from
    /// the usual byte scan. A mark is believed only after the same two checks a snapshot calibration
    /// passes: the recorded length is a line boundary inside the file, and the prefix before it still
    /// hashes to the recorded witness. A refused mark costs a scan, never a wrong count.
    /// </summary>
    private ulong StreamEnd(FileStream stream, string path, Guid actorId)
    {
        var header = JsonlStreamHeader.ReadAtStart(stream);
        if (
            JsonlTailMark.TryRead(MarkPathFor(actorId), out var mark)
            && TrustedTailMark(stream, path, mark, header)
        )
        {
            // Everything before the mark's length is vouched for; only the tail after it is counted —
            // normally nothing, because the mark is written by the last append that crossed the stride.
            // mark.Version is the ABSOLUTE end version.
            stream.Position = mark.Length;
            var tail = JsonlLines.Scan(stream, fromVersion: 1, mark.Length);
            if (tail.TornTail)
                ReportTornTail(path);
            return mark.Version + tail.Count;
        }

        // A refused mark leaves the stream wherever its own probe read to: scan the hot slice from the
        // header end and add the base back.
        stream.Position = header.Length;
        return header.BaseVersion + ScanHotSlices(stream, 1, header, header.Length, path).Count;
    }

    /// <summary>
    /// Can this tail mark still be believed of <paramref name="stream"/>? The same two questions a
    /// snapshot calibration has to answer: the recorded length is a line boundary INSIDE the file (a
    /// truncated stream fails here), and the prefix before it still hashes to the recorded witness (a
    /// prefix rewritten into another history fails here).
    /// </summary>
    private static bool TrustedTailMark(
        FileStream stream,
        string path,
        JsonlTailMark.Mark mark,
        StreamHeader header
    )
    {
        if (mark.Length > stream.Length)
            return false;

        if (mark.Length < header.Length)
            return false;

        if (mark.Version < header.BaseVersion)
            return false;

        if (mark.Length > 0)
        {
            stream.Position = mark.Length - 1;
            if (stream.ReadByte() != JsonlLines.NewLine)
                return false;
        }

        return CoveredPrefixWitness(path, mark.Length) == mark.Witness;
    }

    private string MarkPathFor(Guid actorId) =>
        Path.Combine(_markRoot, actorId.ToString("D") + ".mark");

    /// <summary>
    /// Write the tail mark when <paramref name="version"/> crossed a <see cref="JsonlTailMark.MarkStride"/>
    /// boundary (or this instance has not written one for the aggregate yet). Best effort: a mark is an
    /// accelerator and a failed write must not fail the append that just succeeded.
    /// </summary>
    private void UpdateTailMark(Guid actorId, string streamPath, ulong version, long position)
    {
        var bucket = version / JsonlTailMark.MarkStride;
        if (_markBuckets.TryGetValue(actorId, out var known) && known == bucket)
            return;

        try
        {
            if (position <= 0)
                return;

            var witness = CoveredPrefixWitness(streamPath, position);
            if (witness == 0)
                return; // "could not be measured" — no mark, so reads take the scan path

            JsonlTailMark.Write(MarkPathFor(actorId), version, position, witness);
            _markBuckets[actorId] = bucket;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // silent: losing the accelerator is not a failed append.
        }
    }

    /// <summary>
    /// The ONE place a read handle is opened, and therefore the one place
    /// <see cref="FilesOpened"/> moves — a write handle is not an open for this counter's purpose.
    /// </summary>
    private FileStream OpenRead(string path) => OpenRead(path, DefaultReadBufferBytes);

    /// <summary>
    /// The same open, for a caller that knows how much it is going to read.
    /// <para>
    /// <paramref name="bufferBytes"/> is <see cref="FileStream"/>'s own read-ahead buffer. Passing
    /// <see cref="UnbufferedBytes"/> turns buffering OFF, so a read lands in the caller's buffer and
    /// nowhere else. That matters to a first-line peek: the default buffer allocates 4 KiB on the first
    /// read (4 913 B/op measured) to serve a read of ~40 bytes, once per stream. A full pass keeps the
    /// default, where read-ahead is the whole point.
    /// </para>
    /// </summary>
    private FileStream OpenRead(string path, int bufferBytes)
    {
        // Counted AFTER the handle exists: the counter measures what a read COSTS, and an open another
        // process refused to share cost this store nothing but an exception.
        var stream = new FileStream(
            path,
            FileMode.Open,
            FileAccess.Read,
            FileShare.ReadWrite | FileShare.Delete,
            bufferBytes
        );
        Interlocked.Increment(ref _filesOpened);
        return stream;
    }

    /// <summary>The read-ahead <see cref="FileStream"/> picks for itself when this store does not care.</summary>
    private const int DefaultReadBufferBytes = 4096;

    /// <summary>No read-ahead: the read goes straight into the caller's buffer.</summary>
    private const int UnbufferedBytes = 1;

    /// <summary>
    /// The path of <paramref name="actorId"/>'s stream, or <see langword="null"/> when THIS format has
    /// no stream for it — the answer every member turns into its "unknown aggregate" branch (an empty
    /// list, version 0, an empty cursor, null).
    /// <para>
    /// <see cref="FileNameFormat.IdOnly"/> derives the name from the id and never looks at the
    /// directory. <see cref="FileNameFormat.TypePrefix"/> resolves through the map; a MISS costs one
    /// filename pass, which also completes the map for every parseable name it finds — a cold start
    /// costs one pass, not one pass per id.
    /// </para>
    /// <para>
    /// PRIVATE on purpose: there are exactly two policies — the read one this method names, and
    /// <see cref="AppendingPathFor"/> — and each caller states which it wants. A resolver exposed "just
    /// in case" is a resolver a later caller reaches for from the WRONG path, and on this path that
    /// mistake is a forked history, not a slow read.
    /// </para>
    /// </summary>
    private string? ReadingPathFor(Guid actorId) => PathFor(actorId, trustRememberedMiss: true);

    /// <summary>
    /// The APPEND path's answer: identical to <see cref="ReadingPathFor"/> except in ONE respect — a
    /// remembered miss is not trusted (see <see cref="ResolveTypeMiss"/>).
    /// </summary>
    private string? AppendingPathFor(Guid actorId) => PathFor(actorId, trustRememberedMiss: false);

    private string? PathFor(Guid actorId, bool trustRememberedMiss)
    {
        if (_options.FileNameFormat != FileNameFormat.TypePrefix)
            return IdOnlyPathFor(actorId);

        if (_typeById.TryGetValue(actorId, out var type))
            return KnownPathFor(actorId, type);

        return ResolveTypeMiss(actorId, trustRememberedMiss);
    }

    /// <summary>
    /// The path a RESOLVED prefix names, plus the one warning the read path owes: an id that two prefixes
    /// claim is still readable (a read is not a guard), but an operator who only ever loads the stream
    /// must not have to wait for a refused append to learn that a second history exists beside it.
    /// </summary>
    private string KnownPathFor(Guid actorId, string type)
    {
        if (_conflictingPrefixes.TryGetValue(actorId, out var conflicting))
        {
            string[] others;
            lock (conflicting)
                others = [.. conflicting];

            _logger?.Warning(
                $"Reading aggregate '{actorId:D}' through prefix '{type}': "
                    + $"{others.Length + 1} stream names in '{_root}' claim this id — "
                    + string.Join(", ", others.Select(path => "'" + path + "'"))
                    + ". An append will be refused until one of them is archived."
            );
        }

        return PrefixedPathFor(actorId, type);
    }

    /// <summary>
    /// Resolve a <see cref="FileNameFormat.TypePrefix"/> MISS — one directory pass per DISTINCT unknown id
    /// (single-flight only merges concurrent probes of the SAME id; repeats of that id are free, a
    /// different id pays its own pass), because re-reading the directory per probe of an id the store has
    /// already learned it does not hold is not worth a pass.
    /// <para>
    /// SINGLE-FLIGHT, on the gate a directory pass already holds: the winner scans, a reader that arrived
    /// while it was scanning answers from the double-check inside the gate, and the ids the map is known
    /// not to hold are remembered so the NEXT probe of them costs no pass at all.
    /// </para>
    /// <para>
    /// WHAT EACH CALLER'S PASS IS. A read re-observes the whole directory (<see cref="ScanTypeMap"/>): that
    /// is the pass a store owes after its map was built, and it is where a rival prefix — for this id or for
    /// any OTHER id the map already holds — gets discovered and registered (B2). An append asks a narrower
    /// question, "does THIS id already have a name here, and under which prefix?", and answers it with a
    /// pass targeted at the id (<see cref="ScanOneId"/>): the answer lives in the names that claim the id, so
    /// materialising, sorting and classifying the whole directory once per NEW id buys nothing the id does
    /// not already determine — it is what made creating N streams cost O(N^2 log N) (audit C2). The map
    /// therefore learns, on the append path, the id being resolved and no other: an id this instance has
    /// never seen is learned when something asks about IT.
    /// </para>
    /// <para>
    /// EITHER WAY IT IS ONE PASS. The counter, the gate and the single-flight are the same for both, which
    /// is why B1c / B9 / B10 keep their arithmetic while the append's per-miss COST is what changed.
    /// </para>
    /// <para>
    /// THE NEGATIVE CACHE IS THE READ PATH'S, and <paramref name="trustRememberedMiss"/> is the whole
    /// difference between the two callers. A read may answer "no stream" from memory: an absence is a fact
    /// about the map THIS instance saw, and a stream another process created beside it is found by the
    /// next pass, not by a probe. An append may NOT — resolving to "no stream" there would create a
    /// SECOND name for an id that already has one, and the file this instance never scanned would become
    /// the other half of a fork. So an append re-scans even when the miss is remembered, and it never
    /// WRITES the cache either: the entry it would record is the one that same append falsifies a moment
    /// later.
    /// </para>
    /// </summary>
    private string? ResolveTypeMiss(Guid actorId, bool trustRememberedMiss)
    {
        lock (_lazyScanGate)
        {
            if (_typeById.TryGetValue(actorId, out var known))
                return KnownPathFor(actorId, known);

            // The map is consulted FIRST, for both callers: a resolved prefix is not an absence, so a
            // stale negative entry can never shadow a stream this instance knows.
            if (trustRememberedMiss && _missingTypes.ContainsKey(actorId))
                return null;

            // TWO callers, TWO passes, and the difference is the QUESTION each one asks.
            //   READ  — re-observe the whole directory. That is what lets a plain read discover a rival
            //           prefix after the map was built, for this id or any other (B2 pins exactly that:
            //           a miss of an id nobody has records the conflict of an id that IS known).
            //   APPEND — ask about THIS id: "does it already have a name here, and under which prefix?"
            //           A whole-directory materialisation + sort cannot answer that any better than a
            //           pass targeted at the id (ScanOneId), and paying it per NEW id is what made
            //           creating N streams O(N^2 log N) (audit C2). The fork this path must never
            //           commit is a second name for THIS id, and the targeted pass sees every name that
            //           could claim it.
            // Both are ONE pass for DirectoryScans and both learn through LearnPrefix, so the counts
            // B1c / B9 / B10 assert are unchanged.
            if (trustRememberedMiss)
                ScanTypeMap();
            else
                ScanOneId(actorId);

            if (_typeById.TryGetValue(actorId, out var type))
                return KnownPathFor(actorId, type);

            if (trustRememberedMiss)
                RememberMissingType(actorId);

            return null;
        }
    }

    /// <summary>
    /// Remember ONE absence for the read path, bounded: past the capacity the set is emptied rather than
    /// grown. IT IS THE ONLY ADDER, and it runs under the scan gate; the single REMOVER
    /// (<see cref="ForgetMissingType"/>) runs outside the gate on purpose.
    /// </summary>
    private void RememberMissingType(Guid actorId)
    {
        if (_missingTypes.Count >= MissingTypeCapacity)
            _missingTypes.Clear();

        _missingTypes.TryAdd(actorId, 0);
    }

    /// <summary>
    /// Drop the ONE remembered miss a successful append of that id has falsified. PER ID, and outside the
    /// scan gate on purpose: an append that learns a new prefix falsifies no other entry, so a wholesale
    /// clear would drop absences that still hold AND serialize every first append of every id against the
    /// one gate a directory pass holds. Under <see cref="FileNameFormat.IdOnly"/> nothing is remembered at
    /// all, so this is never reached there and the counter stays identically zero.
    /// </summary>
    private void ForgetMissingType(Guid actorId)
    {
        if (_missingTypes.TryRemove(actorId, out _))
            Interlocked.Increment(ref _negativeCacheInvalidations);
    }

    /// <summary>
    /// The path a NEW stream takes under <see cref="FileNameFormat.TypePrefix"/>:
    /// <c>&lt;typeName&gt;-&lt;id:D&gt;.jsonl</c>. The caller supplies the type because only the BATCH
    /// knows it, so a store can never form the meaningless <c>-&lt;guid&gt;.jsonl</c> an empty prefix
    /// would produce.
    /// </summary>
    internal string PathForNew(Guid actorId, string typeName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(typeName);
        return PrefixedPathFor(actorId, typeName);
    }

    private string PrefixedPathFor(Guid actorId, string typeName) =>
        Path.Combine(_root, typeName + "-" + actorId.ToString("D") + StreamSuffix);

    /// <summary>
    /// The path of a stream that EXISTS, or <see langword="null"/> when this format has none for
    /// <paramref name="actorId"/> — and the one place a read of a MISSING stream becomes a diagnosis.
    /// <para>
    /// Under <see cref="FileNameFormat.IdOnly"/> the name is derived from the id alone, so this is the
    /// first moment the store learns it has no stream: exactly when the single lazy pass runs
    /// (<see cref="ObserveMissingStream"/>). Under <see cref="FileNameFormat.TypePrefix"/> a miss has
    /// already paid its own pass inside <see cref="ReadingPathFor"/>, and the lazy pass is an IdOnly cost.
    /// </para>
    /// </summary>
    private string? ExistingPathFor(Guid actorId)
    {
        var path = ReadingPathFor(actorId);
        if (path is not null && File.Exists(path))
            return path;

        ThrowIfOccupiedByDirectory(path);
        ObserveMissingStream();
        return null;
    }

    /// <summary>
    /// A stream NAME occupied by a DIRECTORY: the store can neither open it nor create it, and the honest
    /// answer is not "this aggregate is empty" (the read path) or a bare sharing violation (the append
    /// path) but the one sentence that says what is in the way. A null path is just a miss.
    /// </summary>
    private static void ThrowIfOccupiedByDirectory(string? path)
    {
        if (path is null || !Directory.Exists(path))
            return;

        throw new InvalidOperationException(
            $"The stream path '{path}' is a directory: the name is occupied by a directory, so no stream "
                + "file can be read or created there. Move or rename that directory, then retry."
        );
    }

    /// <summary>
    /// The ONE lazy directory pass of an <see cref="FileNameFormat.IdOnly"/> store: run the first time it
    /// observes a stream it does not have, and never again.
    /// <para>
    /// Why it exists: IdOnly derives every path from the id, so a host that only loads and appends BY ID
    /// would never enumerate — and would never learn that its whole directory is in the OTHER layout.
    /// It would write a second stream beside the one it cannot see. One pass at the first miss is what
    /// turns that into the loud whole-directory error, and it costs nothing for a store that only ever
    /// touches streams it already has.
    /// </para>
    /// <para>
    /// A FAILED pass is LATCHED, not swallowed: the misconfiguration is raised again on the next
    /// observation, because a store pointed at the wrong directory must not start answering "empty
    /// aggregate" after one loud error. The latch is also why <see cref="DirectoryScans"/> stops at one —
    /// the directory is never re-scanned per operation.
    /// </para>
    /// </summary>
    /// <exception cref="IOException">
    /// The directory could not be read. LATCHED: the same failure is raised by every later observation
    /// instead of decaying into "this aggregate is empty".
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// The directory is entirely in the OTHER naming format — see
    /// <see cref="MisconfiguredDirectory"/>.
    /// </exception>
    private void ObserveMissingStream()
    {
        // TypePrefix resolves a miss with its own pass (construction, or the path resolver), so the lazy
        // pass is an IdOnly cost: that is the format whose paths are derived without ever looking at the
        // directory.
        if (_options.FileNameFormat != FileNameFormat.IdOnly)
            return;

        var state = Volatile.Read(ref _lazyScanState);
        if (state == LazyScanNotRun)
            state = RunLazyScan();

        // The ORIGINAL exception is re-raised, stack trace and all: an IOException stays an IOException
        // and a misconfiguration keeps the message the operator has to act on.
        if (state == LazyScanFailed)
            ExceptionDispatchInfo.Capture(_lazyScanFailure!).Throw();
    }

    /// <summary>
    /// Run the lazy pass at most ONCE per instance, whatever the concurrency: the winner classifies the
    /// directory (which counts the pass BEFORE it can throw) and publishes the outcome, the losers read
    /// it. A pass that threw publishes the FAILURE, so every later observation raises it again.
    /// </summary>
    private int RunLazyScan()
    {
        lock (_lazyScanGate)
        {
            var state = Volatile.Read(ref _lazyScanState);
            if (state != LazyScanNotRun)
                return state;

            try
            {
                ScanRoot();
                state = LazyScanDone;
            }
            catch (Exception ex)
                when (ex is IOException or UnauthorizedAccessException or InvalidOperationException)
            {
                // The whole-directory misconfiguration AND an unreadable directory are remembered, never
                // treated as "already scanned": a store whose root cannot be read must not start
                // answering "empty aggregate" after one loud failure, and a miss that is retried per
                // observation would pay the failing pass forever.
                _lazyScanFailure = ex;
                state = LazyScanFailed;
            }

            Volatile.Write(ref _lazyScanState, state);
            return state;
        }
    }

    // ── Classification: the ONE pass every scan is built on ──────────────────────────────────

    /// <summary>
    /// A stream file a classification pass recognised under the CONFIGURED format, with its name already
    /// parsed. The length is directory METADATA — no file is opened to learn whether an entry is a stream
    /// or a zero-length leftover.
    /// </summary>
    private readonly record struct StreamEntry(
        FileInfo File,
        StreamNameKind Kind,
        string Type,
        Guid Id
    );

    /// <summary>
    /// ONE pass over the root's entries, and the only place a directory is classified. Every entry lands
    /// in exactly one of the <see cref="StreamNameKind"/> buckets, and the buckets are what turn a mixed
    /// directory into a diagnosis instead of an empty enumeration:
    /// <list type="bullet">
    /// <item><see cref="StreamNameKind.ConfiguredMatch"/> — returned to the caller.</item>
    /// <item><see cref="StreamNameKind.ConfiguredOtherType"/> — also returned, marked, when
    /// <c>firstEventType</c> names the query: the configured format, another type. NO counter moves and
    /// NOTHING is logged — one store directory normally holds many stream types.</item>
    /// <item><see cref="StreamNameKind.OtherFormat"/> — added to <see cref="ForeignFormatFiles"/>
    /// (monotonic) and reported as ONE warning for the whole pass, not one per file: a half-migrated
    /// directory would otherwise emit thousands of lines.</item>
    /// <item><see cref="StreamNameKind.UnparseableId"/> and <see cref="StreamNameKind.Foreign"/> — one
    /// skipped name each, counted and reported individually: an unreadable name is a problem with that
    /// NAME, not with the directory.</item>
    /// </list>
    /// <para>
    /// A pass that finds ZERO configured HISTORIES and SOME OTHER-LAYOUT HISTORIES throws: the store is
    /// pointed at a directory of the other layout, and the honest answer is an error naming both formats
    /// and both counts — not "this store is empty", which is how a whole history disappears from view.
    /// Both counts are of NON-EMPTY files (<c>otherNonEmpty</c> for the foreign side): a zero-length file
    /// is a failed append's leftover, not a history.
    /// </para>
    /// </summary>
    /// <param name="firstEventType">
    /// The type the caller queries, or <see langword="null"/> when the pass has no query (learning the
    /// <c>id → type</c> map): with a query, a configured name of another type is marked
    /// <see cref="StreamNameKind.ConfiguredOtherType"/> instead of
    /// <see cref="StreamNameKind.ConfiguredMatch"/>.
    /// </param>
    private List<StreamEntry> ScanRoot(string? firstEventType = null)
    {
        // The pass counts as a pass BEFORE anything can throw at it, so a scan that diagnoses a
        // misconfiguration still shows up in DirectoryScans.
        Interlocked.Increment(ref _directoryScans);

        var root = new DirectoryInfo(_root);
        if (!root.Exists)
        {
            // A root that does not exist is an EMPTY store — a store that only reads must not create it.
            // A root that exists as a FILE is not: nothing can be enumerated, opened or written there, so
            // the pass raises the IO failure the enumeration would have raised. The lazy pass LATCHES it,
            // which is what keeps a misconfigured root from costing one failing pass per observation.
            if (File.Exists(_root))
                throw RootIsAFile(_root);

            return [];
        }

        var streams = new List<StreamEntry>();
        long configured = 0;
        long other = 0;
        long otherNonEmpty = 0;

        // ENUMERATE IN Ordinal ORDER, not in file-system order: the map's "first name wins" rule must not
        // mean "first name the OS happened to return". Windows lists lexically and Linux does not, so an
        // unordered pass resolves a two-name directory to a DIFFERENT history per platform (B8 was flaky on
        // Linux for exactly this). Sorting here keeps the rule "first name wins" and makes that first name
        // the same everywhere; a rival that appears later still cannot steal the primary (B2).
        foreach (
            var file in root.EnumerateFiles().OrderBy(static f => f.Name, StringComparer.Ordinal)
        )
        {
            var kind = JsonlNames.Classify(
                file.Name,
                _options.FileNameFormat,
                out var type,
                out var id
            );

            switch (kind)
            {
                case StreamNameKind.ConfiguredMatch:
                    // Counted by HISTORY, not by name: a ZERO-LENGTH file is a leftover a failed append
                    // leaves behind (rev 5), and it speaks for no history at all. Counting it would let
                    // one leftover raise "configured" to 1 and swallow the whole-directory diagnosis —
                    // a directory of the other layout plus a leftover would enumerate an empty system
                    // in silence, which is the one outcome this rule exists to prevent.
                    if (file.Length > 0)
                        configured++;
                    streams.Add(
                        new StreamEntry(
                            file,
                            firstEventType is not null
                            && type.Length > 0
                            && !string.Equals(type, firstEventType, StringComparison.Ordinal)
                                ? StreamNameKind.ConfiguredOtherType
                                : StreamNameKind.ConfiguredMatch,
                            type,
                            id
                        )
                    );
                    break;

                case StreamNameKind.OtherFormat:
                    // Counted twice, and the two counts answer two different questions. By NAME for the
                    // warning and the monotonic duplicate gate (every foreign entry is worth reporting),
                    // by HISTORY for the whole-directory diagnosis below: a zero-length leftover in the
                    // other layout holds no history at all, so a directory of leftovers is an EMPTY store.
                    other++;
                    if (file.Length > 0)
                        otherNonEmpty++;
                    break;

                default:
                    // UnparseableId and Foreign: one name, one count, one warning each.
                    SkipFileName(file.FullName);
                    break;
            }
        }

        if (other > 0)
        {
            Interlocked.Add(ref _foreignFormatFiles, other);
            _logger?.Warning(
                $"{other} file(s) in '{_root}' use the other naming format "
                    + $"({JsonlNames.Describe(JsonlNames.Opposite(_options.FileNameFormat))}); this store "
                    + $"reads {JsonlNames.Describe(_options.FileNameFormat)} names only and ignores the "
                    + "rest of the directory."
            );
        }

        // HISTORIES, not names: a directory holding nothing but zero-length files of the other layout is
        // not misconfigured, it is empty — and treating it as misconfigured would throw, latch and raise
        // on every later observation of a store that has no history to lose.
        if (configured == 0 && otherNonEmpty > 0)
            throw MisconfiguredDirectory(configured, otherNonEmpty);

        return streams;
    }

    /// <summary>
    /// The root of a store that cannot have streams: the path exists, and it is a FILE. The IO failure is
    /// the honest answer — the enumeration, the opens and the creates all fail on it — and it is the one
    /// a caller can act on, unlike the empty enumeration a silent "not a directory" would produce.
    /// </summary>
    private static IOException RootIsAFile(string root) =>
        new(
            $"The store root '{root}' is a file, not a directory: no stream can be enumerated, opened or "
                + "created there. Point the store at a directory."
        );

    /// <summary>
    /// The loud outcome for a store pointed at a directory of the OTHER layout. Both formats are named,
    /// both counts are stated and the remedy is spelled out: without it the store starts, enumerates
    /// nothing, and the operator sees an empty system instead of a broken one.
    /// </summary>
    private InvalidOperationException MisconfiguredDirectory(long configured, long other) =>
        new(
            $"Misconfigured store root '{_root}': configured: {configured}, other-format: {other}. This "
                + $"store reads {JsonlNames.Describe(_options.FileNameFormat)} names and found none, while "
                + $"{other} file(s) are named for "
                + $"{JsonlNames.Describe(JsonlNames.Opposite(_options.FileNameFormat))}. Enumerating it "
                + "would report an empty system instead of a misconfigured one. Migrate the directory, or "
                + "move the files that do not belong to this store out of it, or set "
                + $"'{nameof(JsonlEventStoreOptions)}.{nameof(JsonlEventStoreOptions.FileNameFormat)} = "
                + $"FileNameFormat.{JsonlNames.Opposite(_options.FileNameFormat)}'."
        );

    /// <summary>
    /// Record one configured-format name in the <c>id → type</c> map. The FIRST name wins — the prefix is
    /// fixed when the stream is created — and a SECOND, different one is remembered as a CONFLICT: two
    /// coexisting prefixes for one id are two histories, so an append for that id must refuse instead of
    /// extending whichever name the map happened to learn first.
    /// </summary>
    internal void LearnPrefix(Guid id, string type)
    {
        if (_typeById.TryAdd(id, type))
        {
            // The map GREW. Nothing is dropped from the negative cache here: a resolved prefix is checked
            // BEFORE the cache, so an entry for THIS id can never shadow it, and an entry for ANOTHER id
            // is still a fact about the map this instance saw (the documented staleness). Dropping here
            // would cost the scan gate on every learned prefix — the append hot path most of all.
            return;
        }

        if (!_typeById.TryGetValue(id, out var known))
            return;

        if (!string.Equals(known, type, StringComparison.Ordinal))
            RecordConflictingPrefix(id, PrefixedPathFor(id, type));
    }

    /// <summary>
    /// Add ONE rival name to an id's conflict list. A list, not a single path: the refusal has to name
    /// every file, and it is guarded because a pass may run while another thread resolves a path — the
    /// only mutation is an append, and a path is never removed.
    /// </summary>
    private void RecordConflictingPrefix(Guid id, string path)
    {
        var paths = _conflictingPrefixes.GetOrAdd(id, static _ => []);
        lock (paths)
        {
            if (!paths.Contains(path, StringComparer.Ordinal))
                paths.Add(path);
        }
    }

    /// <summary>
    /// The duplicate guard: one aggregate, ONE layout and ONE prefix. It runs in
    /// <c>AppendAsync</c> before the encode, so a refused append has touched no file at all.
    /// </summary>
    private void GuardAmbiguousStream(Guid actorId, string streamPath)
    {
        // 1. SEVERAL prefix names for one id, seen by a classification pass. Nothing was written, so
        //    every history is intact and an operator can still decide which one survives.
        if (_conflictingPrefixes.TryGetValue(actorId, out var conflicting))
            throw DuplicatePrefixNames(actorId, streamPath, conflicting);

        if (_options.FileNameFormat == FileNameFormat.TypePrefix)
        {
            // 2. The OTHER layout's name IS derivable from the id, so this check is one stat and it is
            //    never gated: a mixed directory cannot grow a second history through this store.
            var otherPath = IdOnlyPathFor(actorId);
            if (new FileInfo(otherPath) is { Exists: true, Length: > 0 })
                throw MixedLayout(actorId, streamPath, otherPath, _options.FileNameFormat);

            return;
        }

        // 3. Under IdOnly the other layout's prefix lives in the NAME and is not derivable from the id,
        //    so the check costs one directory pass — and a single-format directory must never pay it.
        //    The gate is ForeignFormatFiles, MONOTONIC: once a pass has seen another layout here,
        //    appends check.
        if (Interlocked.Read(ref _foreignFormatFiles) == 0)
            return;

        var candidates = OtherLayoutPathsFor(actorId);

        if (candidates.Count > 1)
        {
            throw new InvalidOperationException(
                $"Aggregate '{actorId:D}' has {candidates.Count} stream names in the other naming format: "
                    + string.Join(", ", candidates.Select(path => "'" + path + "'"))
                    + ". The prefix is fixed when a stream is created, so the store cannot tell which "
                    + "history an append belongs to. Archive all but one of the files, then retry the "
                    + "append."
            );
        }

        // The pass returned NON-EMPTY names only, so the single candidate is a second history for this
        // id and the append is refused.
        if (candidates.Count == 1)
            throw MixedLayout(actorId, streamPath, candidates[0], _options.FileNameFormat);
    }

    /// <summary>
    /// ONE id with several stream NAMES in the configured layout: the refusal names the path an append
    /// resolves to and EVERY other name found, so one message carries the whole cleanup.
    /// </summary>
    private InvalidOperationException DuplicatePrefixNames(
        Guid actorId,
        string streamPath,
        List<string> conflicting
    )
    {
        string[] others;
        lock (conflicting)
            others = [.. conflicting];

        var names = string.Join(
            ", ",
            new[] { streamPath }.Concat(others).Select(path => "'" + path + "'")
        );

        return new(
            $"Aggregate '{actorId:D}' has {others.Length + 1} stream names in '{_root}': {names}. A "
                + "stream's prefix is fixed when it is created, so the store cannot tell which history "
                + "an append belongs to. Archive all but one of the files, then retry the append."
        );
    }

    /// <summary>
    /// Every name in the OTHER layout that <paramref name="actorId"/> may already have here — empty for a
    /// single-format directory, and never a leftover: a ZERO-LENGTH file is not a stream (rev 5 lets a
    /// failed append leave one), so it is no rival and does not count towards the multi-candidate
    /// refusal. The caller owns the gate on this directory pass.
    /// </summary>
    private List<string> OtherLayoutPathsFor(Guid actorId)
    {
        // This is a directory pass like any other, and it is the only one an append in a MIXED directory
        // pays: leaving it uncounted would hide the exact cost the guard exists to make visible.
        Interlocked.Increment(ref _directoryScans);

        var matches = new List<string>();

        var root = new DirectoryInfo(_root);
        if (!root.Exists)
            return matches;

        foreach (var file in root.EnumerateFiles())
        {
            if (
                JsonlNames.TryParseOtherFormat(file.Name, _options.FileNameFormat, out var id)
                && id == actorId
                // A zero-length file is a leftover, not a candidate: two of them for one id are zero
                // histories, and refusing the append over them would block a stream with no rival.
                && file.Length > 0
            )
                matches.Add(file.FullName);
        }

        return matches;
    }

    /// <summary>
    /// A stream of one id living in BOTH layouts. The two files hold two histories and this store never
    /// merges them: the append is refused before a byte is written, and both paths are named.
    /// </summary>
    private static InvalidOperationException MixedLayout(
        Guid actorId,
        string streamPath,
        string otherPath,
        FileNameFormat configured
    ) =>
        new(
            $"Aggregate '{actorId:D}' already has a non-empty stream in the OTHER naming format: "
                + $"'{otherPath}'. This append targets '{streamPath}'. The two layouts are never merged, "
                + "so one of the two histories would be lost. Migrate the directory, move the files that "
                + "do not belong to this store out of it, or set "
                + $"'{nameof(JsonlEventStoreOptions)}.{nameof(JsonlEventStoreOptions.FileNameFormat)} = "
                + $"FileNameFormat.{JsonlNames.Opposite(configured)}'."
        );

    /// <summary>
    /// ONE filename pass over the root: fills the <c>id → type</c> map from every PARSEABLE, NON-EMPTY
    /// name. It reads directory metadata only (no file is opened, so it costs one
    /// <see cref="DirectoryScans"/> and no <see cref="FilesOpened"/>), and a root that does not exist
    /// yields an empty map — a store that only reads must not create the directory, and a missing
    /// directory is an empty store, not a failure.
    /// <para>
    /// It runs ONCE, at construction. A resolve pays <see cref="ScanOneId"/> instead: re-deriving the whole
    /// map for every new id is O(N log N) per id, and a whole directory's worth of learned prefixes is not
    /// what the resolve was asking for.
    /// </para>
    /// </summary>
    private void ScanTypeMap()
    {
        foreach (var entry in ScanRoot())
        {
            // A zero-length file is not a stream: a failed append leaves one, and it carries no type.
            if (entry.File.Length == 0)
                continue;

            LearnPrefix(entry.Id, entry.Type);
        }
    }

    /// <summary>
    /// The ONE-ID version of <see cref="ScanTypeMap"/>: every name in this directory that CLAIMS
    /// <paramref name="actorId"/> under the configured format, learned in the order a whole-directory pass
    /// would have learned them.
    /// <para>
    /// WHY IT EXISTS. A resolve answers one question — "does this id already have a stream here, and under
    /// which prefix?" — and a whole-directory pass answered it by materialising every
    /// <see cref="FileInfo"/> in the root, sorting all of them and classifying all of them, once per NEW
    /// id: creating N streams cost O(N^2 log N). Only the id matters to the question, and under
    /// <see cref="FileNameFormat.TypePrefix"/> a name that parses as this id is FORCED into one shape —
    /// <c>&lt;type&gt;-&lt;id:D&gt;.jsonl</c>, because <see cref="JsonlNames.TrySplitTypePrefix"/> reads the
    /// id with <c>Guid.TryParseExact(..., "D")</c> — so the FILE SYSTEM can filter the directory and the
    /// managed code only ever sees the handful of entries that can possibly matter.
    /// </para>
    /// <para>
    /// IT IS A PASS, NOT A SHORTCUT. It counts as one <see cref="DirectoryScans"/>, it is taken under the
    /// same gate, and it learns through <see cref="LearnPrefix"/> like every other pass — which is what
    /// keeps <c>first name wins</c> and the rival-prefix CONFLICT registration identical to the
    /// whole-directory pass's (B1c, B9, G5e).
    /// </para>
    /// <para>
    /// IT IS THE APPEND PATH'S PASS (<see cref="ResolveTypeMiss"/> selects it with
    /// <c>trustRememberedMiss: false</c>). A READ keeps the whole-directory pass, because that pass is where
    /// a rival prefix for an id the map ALREADY KNOWS gets discovered — the documented window B2 closes on
    /// the next read rather than on an append.
    /// </para>
    /// <para>
    /// WHAT IT DOES NOT DO, stated because a future reader will look for it: it classifies no OTHER entry,
    /// so it neither counts a foreign or unparseable name (<see cref="SkippedFileNames"/>,
    /// <see cref="ForeignFormatFiles"/>) nor raises the whole-directory misconfiguration diagnosis. Those
    /// are facts about the DIRECTORY, and the passes that answer them — construction, and every
    /// enumeration — still run and still raise them (G6 pins the construction one). Re-deriving them once
    /// per new id is exactly the cost this method exists to remove.
    /// </para>
    /// </summary>
    /// <exception cref="IOException">
    /// The root exists as a FILE, so nothing can be enumerated there — the same answer
    /// <see cref="ScanRoot"/> gives, for the same reason.
    /// </exception>
    private void ScanOneId(Guid actorId)
    {
        // A pass counts as a pass BEFORE anything can throw at it (the rule ScanRoot follows), so a probe
        // that diagnoses an unreadable root still shows up in DirectoryScans.
        Interlocked.Increment(ref _directoryScans);

        var root = new DirectoryInfo(_root);
        if (!root.Exists)
        {
            // The two answers ScanRoot gives, because they are the STORE's answers, not the pass's: a root
            // that does not exist is an EMPTY store (and a store that only reads must not create it), while
            // a root that exists as a FILE is the IO failure every open and create there would raise.
            if (File.Exists(_root))
                throw RootIsAFile(_root);

            return;
        }

        // The suffix every claiming name ends with. NOT a guess and NOT a heuristic: the id in a stream
        // name is parsed with the D format (see the remarks above), so "<type>-<id:D>.jsonl" is the only
        // shape a name that claims this id can have.
        var suffix = "-" + actorId.ToString("D") + JsonlNames.StreamSuffix;

        var claims = new List<(string Name, string Type)>();
        foreach (var file in root.EnumerateFiles("*" + suffix))
        {
            // The pattern is a SUPERSET of the matches: "Type-With-Hyphens-<id>.jsonl" ends in this id's
            // suffix and is NOT a stream of it (the classifier splits at the FIRST '-'). The SAME
            // classifier a whole-directory pass uses decides here, so the two can never disagree about
            // what a stream name is.
            if (
                JsonlNames.Classify(file.Name, _options.FileNameFormat, out var type, out var id)
                    is not StreamNameKind.ConfiguredMatch
                || id != actorId
            )
                continue;

            // A zero-length file is not a stream: a failed append leaves one behind, it carries no type,
            // and it must not shadow the name it occupies — the rule ScanTypeMap applies, unchanged.
            if (file.Length == 0)
                continue;

            claims.Add((file.Name, type));
        }

        if (claims.Count == 0)
            return;

        // "FIRST NAME WINS" has to mean the same first name a whole-directory pass would have chosen, and
        // that pass sorts by Ordinal precisely because the file system's own order is not portable (Windows
        // lists lexically, Linux does not). Ordinal order over this SUBSET is the whole directory's order
        // restricted to it, so an id claimed by two prefixes still resolves to the same history as before.
        if (claims.Count > 1)
            claims.Sort(static (left, right) => string.CompareOrdinal(left.Name, right.Name));

        // LearnPrefix, never a bare TryAdd: a SECOND prefix for this id must be REGISTERED as a conflict
        // (RecordConflictingPrefix), which is what makes the next append refuse instead of extending one of
        // two histories.
        foreach (var (_, type) in claims)
            LearnPrefix(actorId, type);
    }

    /// <summary>
    /// The path under <see cref="FileNameFormat.IdOnly"/>: the id alone, no directory knowledge. Also
    /// the path a <see cref="FileNameFormat.TypePrefix"/> store must check when it wants to know whether
    /// the OTHER format already holds this aggregate.
    /// </summary>
    internal string IdOnlyPathFor(Guid actorId) =>
        Path.Combine(_root, actorId.ToString("D") + StreamSuffix);

    /// <summary>
    /// Is <paramref name="fileName"/> the CANONICAL <c>&lt;id:D&gt;.jsonl</c> spelling of this id?
    /// <para>
    /// This is the guard on the enumeration's path shortcut, and it is a guard rather than a formality:
    /// the name grammar accepts a GUID in ANY hex case (<see cref="Guid.TryParseExact(string?, string, out Guid)"/>
    /// does), so a file called <c>AB12…-….jsonl</c> classifies as this id's stream while
    /// <see cref="IdOnlyPathFor"/> — and therefore every read of it — spells the name in lower case. On a
    /// case-sensitive file system those are two different names, and taking the entry's name there would
    /// answer for a stream the store's own path never reaches.
    /// </para>
    /// <para>
    /// The comparison is done in a stack buffer: this runs once per stream in the enumeration and its
    /// whole purpose is to stop allocating strings.
    /// </para>
    /// </summary>
    private static bool IsCanonicalIdOnlyName(Guid id, string fileName)
    {
        Span<char> canonical = stackalloc char[36 + 6];
        if (!id.TryFormat(canonical, out var written, "D"))
            return false;

        StreamSuffix.AsSpan().CopyTo(canonical[written..]);
        return fileName.AsSpan().SequenceEqual(canonical[..(written + StreamSuffix.Length)]);
    }

    private string SnapshotPathFor(Guid actorId) =>
        Path.Combine(_snapshotRoot, actorId.ToString("D") + SnapshotSuffix);

    /// <summary>
    /// Encode the batch as ONE buffer: <c>json</c> + newline per event, never split.
    /// <para>
    /// The accepted set is <c>TEventBase</c> <b>∪</b> every event type this store's bindings carry (D3):
    /// a saga stream necessarily mixes the consumer's own events with the framework's terminal
    /// <see cref="SagaCompleted"/>, which cannot derive from the consumer's base. That does NOT open a
    /// second write path — a mixed batch is one buffer, one write, one flush, and an event that is
    /// neither is still refused before the file exists.
    /// </para>
    /// </summary>
    private byte[] Encode(IReadOnlyList<IEvent> events, string path)
    {
        using var buffer = new MemoryStream();
        for (var i = 0; i < events.Count; i++)
        {
            EncodeEvent(events[i], i, path, buffer);
            buffer.WriteByte(JsonlLines.NewLine);
        }

        return buffer.ToArray();
    }

    /// <summary>
    /// Encode ONE event into the batch's buffer, by the route its type has: the store's base type, a
    /// binding, or nothing at all (a refusal).
    /// </summary>
    private void EncodeEvent(IEvent? domainEvent, int index, string path, MemoryStream buffer)
    {
        // The declared route. Bounded by the store's generic argument since v2026.9.0, and untouched
        // here: an event that is a TEventBase produces exactly the bytes it produced before bindings
        // existed, discriminator included (the generated polymorphic writer supplies it).
        if (domainEvent is TEventBase declaredBaseEvent)
        {
            byte[] json;
            try
            {
                json = JsonSerializer.SerializeToUtf8Bytes(declaredBaseEvent);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw Wrap(ex, path, "serialize");
            }

            buffer.Write(json);
            return;
        }

        // The BOUND route (D2). Same discriminator idea as a [PicoDerivedType] event, but the tag comes
        // from the bindings and the payload from the CONCRETE serializer, so the payload is written
        // exactly as its own type writes it.
        if (
            domainEvent is not null
            && _bindings.TryGetBinding(
                domainEvent.GetType(),
                out var tag,
                out var write,
                out var prefix
            )
        )
        {
            // Wrapped by WrapBound, NEVER by Wrap: its remedy ("[PicoDerivedType] on the base") is
            // wrong advice for a bound type, whose serializer is generated in its OWN assembly. The
            // failure costs nothing but the append — nothing has been written and no file exists.
            byte[] payload;
            try
            {
                payload = write(domainEvent);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw WrapBound(ex, "serialize", path, tag, domainEvent.GetType());
            }

            // The splice below DROPS the payload's opening brace and assumes a member list behind it, so
            // the payload HAS to be a JSON object. An array (`[1,2]`), a scalar (`42`), a literal `null`
            // or an empty payload would be framed into a line that is not JSON at all — invisible here
            // and fatal on read-back, possibly after the line reached an archive. A consumer's
            // `RegisterCustom<T>` can supply a non-object payload (it replaces the top-level writer for
            // the type it is given), so this is a REACHABLE refusal and not an invariant nobody can
            // violate: it costs two comparisons, which is the right price for the only failure in this
            // method that could corrupt a file instead of throwing. The bound type is named, and so is
            // WHAT arrived, because the defect is in that type's own writer.
            // "Is an object" is a question about the first BYTE OF JSON, not about byte 0: a writer that
            // indents, or that opens with a newline, produced a perfectly valid object, and a `payload[0]`
            // test refused it with the wording that belongs to `[1,2]`. So the same whitespace skip the
            // memberless test uses runs first, and every index below is relative to the brace it finds.
            // A payload with nothing behind its brace (`{`) is not an object either: there is nothing to
            // frame, and splicing it would emit `{"$type":"t",` — so the memberless check refuses to run
            // past the end rather than inventing a close.
            var objectStart = 0;
            SkipJsonWhitespace(payload, ref objectStart);
            var opensAnObject = objectStart < payload.Length && payload[objectStart] == (byte)'{';
            var memberStart = objectStart + 1;
            if (opensAnObject)
            {
                SkipJsonWhitespace(payload, ref memberStart);
            }

            if (!opensAnObject || memberStart >= payload.Length)
            {
                throw new FormatException(
                    $"Cannot serialize '{path}' as {domainEvent.GetType().FullName} through the event "
                        + $"type binding \"{tag}\": the bound payload is {DescribePayload(payload)}, and "
                        + "a bound line is framed as '{\"$type\":\"<tag>\"' followed by that payload's "
                        + "MEMBERS, so the payload must be a JSON object. Nothing was written. Make sure "
                        + "the type's own serializer writes an object."
                );
            }

            // D2's byte splice, spelled out because every byte here is permanent wire format:
            //   '{"$type":"' + tag + '"' [',' only if the payload has members] + payload[after the brace]
            // The payload's OPENING BRACE IS DROPPED and the payload itself is never rewritten:
            //   {"Result":null}  +  tag  ->  {"$type":"PicoActorSagaCompleted","Result":null}
            //   {}               +  tag  ->  {"$type":"<tag>"}
            // Two ways to get this wrong, both invisible at write time and fatal on read-back (possibly
            // after the line reached an archive): keeping the payload's brace AND joining with a comma
            // gives {"$type":"t",{"Result":null}; joining a memberless payload with a comma gives
            // {"$type":"t",} — and a trailing comma is not JSON.
            // "Has members" is a question about the JSON behind the dropped brace, NOT about the payload's
            // LENGTH and not about WHERE the closing brace sits: `{}`, `{ }`, `{  }` and a memberless
            // payload that ends with a newline are ONE shape, and both a length test and a
            // "the brace is at Length - 1" test called the whitespace ones "has members" — writing
            // `{"$type":"t", }` and `{"$type":"t",}` respectively, neither of them JSON. So the first
            // non-whitespace byte BEHIND the brace decides: a `}` means memberless, and the line is
            // closed right behind the discriminator.
            // The opening bytes are the BINDING's, not this event's (M2): precomputed and frozen with the
            // table, so a bound append interpolates nothing and encodes nothing.
            buffer.Write(prefix);
            if (payload[memberStart] == (byte)'}')
            {
                buffer.WriteByte((byte)'}');
                return;
            }

            // Written from just behind the BRACE, never from byte 0, so blanks a writer put in front of
            // its object cannot drag in front of the discriminator; whatever sits between the brace and
            // the first member follows the comma, which is exactly where JSON allows whitespace.
            buffer.WriteByte((byte)',');
            buffer.Write(payload, objectStart + 1, payload.Length - objectStart - 1);
            return;
        }

        throw new ArgumentException(
            $"Event at index {index} is {domainEvent?.GetType().FullName ?? "null"}, which is not a "
                + $"{typeof(TEventBase).FullName}. A stream's event type is fixed by the store's "
                + "generic argument — register every concrete event with [PicoDerivedType] on "
                + $"{typeof(TEventBase).FullName}. "
                + "An event that cannot derive from that base — a framework event, or one owned by "
                + "another assembly — is written by BINDING it instead: "
                + "JsonlEventStoreOptions.EventTypeBindings.Add<T>(\"tag\").",
            // The PUBLIC parameter of AppendAsync, and the name this refusal has always reported.
            "events"
        );
    }

    /// <summary>
    /// Construction-time guard (I1): a tag may have ONE owner. A bound tag that
    /// <typeparamref name="TEventBase"/>'s own polymorphic reader ALREADY recognises belongs to the
    /// <c>[PicoDerivedType]</c> registration that declares it, and the READ path asks the BINDINGS first
    /// (<c>DeserializeLine</c> tries the tag's binding before the polymorphic reader ever runs), so a
    /// binding on that tag does not lose to the base — it WINS, and every line the base already wrote
    /// under the tag is deserialized as the bound type, with the base's event type and its members gone.
    /// The write path cannot notice (it splices whatever tag it was given), which is what makes this a
    /// SILENT substitution instead of a failure.
    /// <para>
    /// The probe is the READ PATH'S OWN CALL — <c>Deserialize&lt;TEventBase&gt;</c> over a
    /// discriminator-only object — not an attribute scan: the same closed call site keeps AOT and the
    /// reader's semantics identical to the ones a real read gets, and it costs one deserialization per
    /// bound tag, once per store. A derived event whose members are missing deserializes happily from an
    /// otherwise empty object, so "RETURNED instead of throwing" is the signal: a returned event means
    /// the base's reader SUCCESSFULLY parsed this tag, i.e. the tag is taken.
    /// </para>
    /// <para>
    /// A throw means the base's reader does not claim this tag — a <see cref="FormatException"/> for a
    /// discriminator it does not know, and any other failure (a base with no generated serializer at all
    /// throws <see cref="InvalidOperationException"/> for EVERY payload) is equally NOT evidence of a
    /// clash. Refusing on those would make the store unconstructible over a base type that is merely
    /// unwritable, which is a different failure with its own diagnosis, on the first write.
    /// </para>
    /// <para>
    /// KNOWN RESIDUAL HOLE — the criterion is "the base's reader SUCCESSFULLY parses the tag, therefore
    /// the tag is taken", and the public API carries no second signal to ask: "is this discriminator
    /// declared?" has no separate entry point, and the reader is the only oracle — it answers with an
    /// event or an exception. So a derived type whose reader RECOGNISES the tag and then THROWS (a member
    /// the generated decoder cannot honour, a constructor that rejects the default arguments the
    /// memberless probe supplies) reads as "not claimed" and slips through: the construction succeeds,
    /// and the tagged lines the base wrote are then decoded by the binding. <c>Bnd19b</c> pins that as a
    /// documented fact rather than a bug report; a consumer whose event validates its arguments should
    /// give the binding a distinct tag instead of relying on this guard.
    /// </para>
    /// <para>
    /// The attempt leaves NOTHING behind: a deserialization reads its bytes and returns, so the store's
    /// counters, its bindings and the options instance's table are untouched either way — a refusal here
    /// rolls back through the freeze's own transaction, exactly like the assignability refusal.
    /// </para>
    /// </summary>
    private static void ThrowIfBaseReaderNamesTheTag(string tag, Type boundType)
    {
        try
        {
            _ = JsonSerializer.Deserialize<TEventBase>(
                Encoding.UTF8.GetBytes($"{{\"$type\":\"{tag}\"}}")
            );
        }
        catch (Exception)
        {
            // Not claimed — see the summary. The catch is deliberately BROAD, including cancellation: this
            // is a synchronous probe with no token, and the only question it answers is "did the reader
            // return?".
            return;
        }

        throw new InvalidOperationException(
            $"the tag \"{tag}\" is bound to {boundType.FullName} in "
                + $"{nameof(JsonlEventStoreOptions)}.{nameof(JsonlEventStoreOptions.EventTypeBindings)}, "
                + $"but it already names a derived type of {typeof(TEventBase).FullName}: a "
                + $"[PicoDerivedType] registration on {typeof(TEventBase).FullName} declares that same "
                + "$type. The read path asks the bindings BEFORE the polymorphic reader, so a binding on "
                + "this tag wins: every line the base already wrote under it is read back as "
                + $"{boundType.FullName} - the base's event type and its members are lost, silently, "
                + "with no error on the line that names them. One tag, one owner: give the binding a "
                + "tag of its own, or delete the Add line."
        );
    }

    /// <summary>
    /// Read the discriminator of a line IF it is the object's FIRST member (D4). Returns false — "no
    /// discriminator", never an error — for everything else: a line that is not an object, a first member
    /// with another name, a non-string value, an escaped value, a truncated line.
    /// <para>
    /// A PREFIX SCAN, not a search of the line. A payload is free to contain the text of a discriminator,
    /// so an <c>IndexOf</c> over the whole line would find one there and dispatch an unrelated (or
    /// corrupt) line to the wrong binding. The member NAME is matched case-insensitively, exactly as the
    /// generated polymorphic reader matches it; the tag value is returned VERBATIM and the binding lookup
    /// is the case-insensitive one, which is what makes the two readers agree about what a tag is.
    /// </para>
    /// <para>
    /// A library may declare a custom discriminator property name
    /// (<c>[PicoPolymorphic(TypeDiscriminatorPropertyName = …)]</c>): such a stream has no <c>$type</c>
    /// first member, so it is never sniffed here and keeps reading through the
    /// <c>Deserialize&lt;TEventBase&gt;</c> path unchanged.
    /// </para>
    /// </summary>
    private static bool TryReadDiscriminator(ReadOnlySpan<byte> line, out string tag)
    {
        tag = string.Empty;

        var index = 0;
        SkipJsonWhitespace(line, ref index);
        if (index >= line.Length || line[index] != (byte)'{')
            return false;

        index++;
        SkipJsonWhitespace(line, ref index);

        // The FIRST member's name must be `$type`, and it must be a plain (unescaped) JSON string.
        if (index >= line.Length || line[index] != (byte)'"')
            return false;

        index++;
        var nameStart = index;
        while (index < line.Length && line[index] != (byte)'"')
        {
            // THIS STORE never writes an escape (EventTypeBindings.ValidateTag refuses a quote, a
            // backslash and every control character), so a member name that needs one is NOT the
            // discriminator as far as this reader is concerned, and the line falls back to the
            // polymorphic reader. That reader (PicoJetson's) may well resolve an escaped spelling — it
            // parses JSON, this is a prefix scan — and the fallback is exactly where it gets to answer.
            // The earlier wording here claimed "no escape can spell `$type`", which is false: PicoJetson
            // unescapes the name and recognises the discriminator. What this store owes the line is a
            // decision it can make without parsing JSON, and "not plain `$type` → fall back" is it.
            if (line[index] == (byte)'\\')
                return false;
            index++;
        }

        if (index >= line.Length)
            return false; // unterminated name

        if (!Ascii.EqualsIgnoreCase(line[nameStart..index], DiscriminatorName))
            return false;

        index++; // the name's closing quote
        SkipJsonWhitespace(line, ref index);
        if (index >= line.Length || line[index] != (byte)':')
            return false;

        index++;
        SkipJsonWhitespace(line, ref index);
        if (index >= line.Length || line[index] != (byte)'"')
            return false;

        index++;
        var valueStart = index;
        while (index < line.Length && line[index] != (byte)'"')
        {
            // A tag this store wrote never carries an escape (EventTypeBindings.ValidateTag refuses a
            // quote, a backslash and every control character), so an escaped value is not one of ours:
            // the line falls back instead of being half-read.
            if (line[index] == (byte)'\\' || line[index] < 0x20)
                return false;
            index++;
        }

        if (index >= line.Length)
            return false; // unterminated value

        tag = Encoding.UTF8.GetString(line[valueStart..index]);
        return true;
    }

    /// <summary>The six bytes a discriminator member is named with, in the one spelling this store reads.</summary>
    private static ReadOnlySpan<byte> DiscriminatorName => "$type"u8;

    /// <summary>JSON's insignificant whitespace — the four characters a reader may skip between tokens.</summary>
    private static void SkipJsonWhitespace(ReadOnlySpan<byte> line, ref int index)
    {
        while (
            index < line.Length
            && line[index] is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n'
        )
            index++;
    }

    /// <summary>
    /// Deserialize one line by the route its discriminator names (D4).
    /// <para>
    /// A tag this store's bindings carry goes through that binding's CLOSED generic: the type the tag
    /// names, read by its OWN serializer (which tolerates the leading <c>$type</c> member the write path
    /// splices in front of it). Everything else — no discriminator, a custom discriminator property name,
    /// a first member that is not a discriminator, a tag nobody bound — goes through the EXISTING
    /// <c>Deserialize&lt;TEventBase&gt;</c> path UNCONDITIONALLY. "The sniffer did not recognise this
    /// line" is never turned into a new error: a corpus written before bindings existed, and a base with a
    /// custom discriminator, keep reading exactly as they do today.
    /// </para>
    /// </summary>
    private IEvent DeserializeLine(ReadOnlySpan<byte> line, string path)
    {
        var sniffed = TryReadDiscriminator(line, out var tag);
        var unboundTag = sniffed ? tag : null;

        if (sniffed && _bindings.TryGetReadBinding(tag, out var boundType, out var read))
        {
            try
            {
                // A BOUND event's reader is a `Func<byte[], IEvent?>` (the generator's closed generic
                // takes an array), so THIS branch — and only this one — materialises the line. The
                // polymorphic reader below reads the span directly.
                if (read(line.ToArray()) is { } boundEvent)
                {
                    Interlocked.Increment(ref _deserializedEvents);
                    return boundEvent;
                }

                // The reader answered null for a line that is not JSON null: tag and payload disagree.
                throw new FormatException("the line deserialized to null");
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // The binding's OWN message: [PicoDerivedType] advice is wrong for a bound event.
                throw WrapBound(ex, "deserialize", path, tag, boundType);
            }
        }

        try
        {
            if (JsonSerializer.Deserialize<TEventBase>(line) is { } domainEvent)
            {
                Interlocked.Increment(ref _deserializedEvents);
                return domainEvent;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A tag that WAS sniffed and is not bound rides along, so the failure names the tags this
            // store could have read — the exception type and the existing wording are untouched.
            throw Wrap(ex, path, "deserialize", unboundTag);
        }

        throw Wrap(
            new FormatException("the line deserialized to null"),
            path,
            "deserialize",
            unboundTag
        );
    }

    /// <summary>
    /// The unbound-line wrap: the three documented PicoJetson failures, with the message naming the base
    /// type and the ONE registration form. The alternative is a bare "Unknown type discriminator" from a
    /// generator the consumer never sees.
    /// </summary>
    /// <param name="unboundTag">
    /// The discriminator the line carried when nothing was bound to it, or null when the sniffer found
    /// none. It only ADDS a clause: the failure is the existing one either way.
    /// </param>
    private Exception Wrap(Exception inner, string path, string action, string? unboundTag = null)
    {
        var message =
            $"Cannot {action} '{path}' as {typeof(TEventBase).FullName}: {inner.Message} "
            + "Every concrete event must be registered with [PicoDerivedType(typeof(T), \"tag\")] on "
            + $"{typeof(TEventBase).FullName} in the assembly that declares it — that is where the "
            + "PicoJetson serializer is generated.";

        if (unboundTag is not null)
        {
            message +=
                $" The tag \"{unboundTag}\" is not one of this store's event type bindings either "
                + $"({_bindings.DescribeTags()}), so neither route could read it: bind the type with "
                + $"{nameof(EventTypeBindings)}.{nameof(EventTypeBindings.Add)} before constructing the "
                + "store if that tag names a bound event.";
        }

        // The exception TYPE is preserved: the docs distinguish the three failures — FormatException
        // for a bad/unknown discriminator or an unregistered derived type, InvalidOperationException
        // when the base itself was never generated.
        return inner is InvalidOperationException
            ? new InvalidOperationException(message, inner)
            : new FormatException(message, inner);
    }

    /// <summary>
    /// The BOUND path's failure, on either leg, wrapped by ONE helper whose advice FITS a bound event.
    /// <see cref="Wrap"/> is deliberately not reused: its remedy ("register the event on
    /// <c>TEventBase</c>") is wrong for a type that cannot derive from the base and does not need to — a
    /// bound type is serialized by its OWN generated serializer, in its OWN assembly. So this message
    /// names the tag, the bound type, the file and WHICH registration the tag came from, because
    /// "look at the binding" is useless advice when the operator never wrote one.
    /// <para>
    /// The remedy is chosen by the LEG as well as by the failure: a write that cannot produce a payload
    /// and a line whose payload cannot be read are different problems with different owners, and one
    /// wording pointed the WRITING caller at a file that did not exist (I2).
    /// </para>
    /// </summary>
    private Exception WrapBound(
        Exception inner,
        string action,
        string path,
        string tag,
        Type boundType
    )
    {
        var source = _bindings.IsFrameworkDefaultTag(tag)
            ? "a framework default this package seeds in the store's constructor"
            : $"a consumer {nameof(EventTypeBindings)}.{nameof(EventTypeBindings.Add)}<{boundType.Name}>(\"{tag}\") call";

        var remedy =
            inner is InvalidOperationException
                // "no serializer registered": routable, but not serializable. The one failure whose
                // remedy is a GENERATION POINT in the assembly that declares the type.
                ? $"there is no generated serializer for {boundType.FullName} reachable from this store, "
                    + "and binding a type registers ROUTING ONLY — it does not make that type "
                    + "serializable. Generate one where the type is declared: "
                    + $"[GenerateSerializer(typeof({boundType.Name}))] on one of that assembly's types, "
                    + $"or a literal JsonSerializer.Serialize/Deserialize<{boundType.Name}> call there."
            // A FormatException family failure, and WHICH leg decides the advice (I2). The action is
            // the literal the two call sites pass: "serialize" is the write leg, "deserialize" the
            // read one.
            : action == "serialize"
                // The WRITE leg: the caller is MID-APPEND, and the one thing it must be told is that
                // this failure wrote NOTHING. The read leg's sentence - "check that the file holds
                // lines this store wrote" — describes a file that does not exist yet, so it sends
                // the operator hunting for a corpus instead of fixing the type that could not
                // produce a payload. What failed here is the type's own OUTPUT, before a byte moved.
                ? "the event could not be written, and nothing was written — no line, no file: "
                    + $"{boundType.FullName}'s own generated serializer failed while producing the "
                    + "payload. A known cause is an untyped 'object?' member carrying a value the "
                    + "wire has no form for: such a member goes out as the runtime value it holds, "
                    + "so a string, number, boolean, array or object round-trips while an arbitrary "
                    + "POCO (or a bare System.Object) does not. The remedy is on the TYPE, not on the "
                    + "file — give the member a concrete type, or pass a value the JSON form covers."
            // The READ leg: the line EXISTS, and its payload is not this type's JSON.
            : $"the payload does not fit the tag: a line tagged \"{tag}\" must carry "
                + $"{boundType.FullName}'s own JSON behind the discriminator. Check that the tag is "
                + "bound to this type, and that the file holds lines this store wrote.";

        var message =
            $"Cannot {action} '{path}' as {boundType.FullName} through the event type binding "
            + $"\"{tag}\": {inner.Message} The tag is registered by {source}, and a bound event is "
            + "serialized by its own type's generated serializer, in the assembly that declares it. "
            + remedy;

        // The type is preserved exactly as Wrap preserves it: the docs distinguish a bad payload
        // (FormatException) from a missing serializer (InvalidOperationException).
        return inner is InvalidOperationException
            ? new InvalidOperationException(message, inner)
            : new FormatException(message, inner);
    }

    private static bool EndsWithNewline(FileStream stream, long length)
    {
        stream.Seek(length - 1, SeekOrigin.Begin);
        return stream.ReadByte() == JsonlLines.NewLine;
    }

    /// <summary>
    /// The first few characters of a bound payload, for the refusal that should never fire: enough for an
    /// operator to see WHAT arrived (`[1,2]`, `42`) without a message that dumps a whole event.
    /// </summary>
    private static string DescribePayload(byte[] payload)
    {
        if (payload.Length == 0)
            return "empty";

        var visible = Encoding.UTF8.GetString(payload, 0, Math.Min(payload.Length, 12));
        return payload.Length > 12 ? $"'{visible}...'" : $"'{visible}'";
    }

    /// <summary>Offset just after the last newline (0 when the file has none) — the truncation point.</summary>
    private static long FindLastNewline(FileStream stream, long length)
    {
        var buffer = new byte[8192];
        var position = length;
        while (position > 0)
        {
            var chunk = (int)Math.Min(buffer.Length, position);
            position -= chunk;
            stream.Seek(position, SeekOrigin.Begin);
            stream.ReadExactly(buffer, 0, chunk);
            for (var i = chunk - 1; i >= 0; i--)
            {
                if (buffer[i] == JsonlLines.NewLine)
                    return position + i + 1;
            }
        }

        return 0;
    }

    /// <summary>
    /// The single pass over a stream: the event count, the byte offset at which
    /// <c>fromVersion</c> starts, and whether the pass reported a torn tail — the append's repair step
    /// needs to know, so one fragment is never reported twice for one append.
    /// </summary>
    private readonly record struct Scan(
        ulong Count,
        ulong BaseVersion,
        long HeaderLength,
        long Offset,
        bool TornTail,
        long EndOffset
    )
    {
        internal ulong End => BaseVersion + Count;
    }

    /// <summary>
    /// Read the stream header at the START of <paramref name="stream"/> and count the HOT slice after it,
    /// recording the absolute byte offset at which the <paramref name="fromVersion"/>-th hot event starts.
    /// <paramref name="fromVersion"/> is HOT-RELATIVE (1 = the first hot event); offsets are absolute file
    /// offsets. No JSON validation: the count is a LINE count.
    /// </summary>
    private Scan ScanStream(Stream stream, ulong fromVersion, string path)
    {
        var header = JsonlStreamHeader.ReadAtStart(stream);
        return ScanHotSlices(stream, fromVersion, header, header.Length, path);
    }

    /// <summary>
    /// The same pass over a stream positioned at <paramref name="startOffset"/> (after the header line,
    /// or at a verified tail mark's length). The walk itself lives in JsonlLines (the ONE line rule); the
    /// torn-tail warning and counter are raised once per pass that saw a fragment.
    /// </summary>
    private Scan ScanHotSlices(
        Stream stream,
        ulong fromVersion,
        StreamHeader header,
        long startOffset,
        string path
    )
    {
        var scanned = JsonlLines.Scan(stream, fromVersion, startOffset);
        if (scanned.TornTail)
            ReportTornTail(path);

        return new Scan(
            scanned.Count,
            header.BaseVersion,
            header.Length,
            scanned.Offset,
            scanned.TornTail,
            scanned.EndOffset
        );
    }

    private void ReportTornTail(string path)
    {
        Interlocked.Increment(ref _tornTailLines);
        _logger?.Warning(
            $"Ignoring the unterminated final line of '{path}': a torn append is a crash artefact, "
                + "never an event. The next append truncates it."
        );
    }

    private void SkipFileName(string file)
    {
        Interlocked.Increment(ref _skippedFileNames);

        // The message names the configuration instead of one fixed layout: this store may be reading
        // "<id>.jsonl" OR "<type>-<id>.jsonl", so claiming a stream is "always <guid>.jsonl" would
        // misdirect the operator who just added the file this warning is about.
        _logger?.Warning(
            $"Skipping '{file}' during enumeration: it is not a stream name in the configured format "
                + $"({JsonlNames.Describe(_options.FileNameFormat)})."
        );
    }
}

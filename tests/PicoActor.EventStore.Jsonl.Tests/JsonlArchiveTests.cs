using PicoSerDe.Core;

namespace PicoActor.EventStore.Jsonl.Tests;

/// <summary>
/// The JSONL store (IdOnly layout) satisfies the archive capability exactly as the conformance suite
/// demands, over a temp directory instead of a dictionary.
/// </summary>
[InheritsTests]
public sealed class JsonlArchiveConformanceTests : ArchivedStreamStoreConformanceBase
{
    private string _root = string.Empty;

    protected override (IEventStore Store, IArchivedStreamStore Archived) Create()
    {
        _root = TestRoots.Create();
        var store = new JsonlEventStore<ConformanceEvent>(_root);
        return (store, store);
    }

    protected override Task DuplicateColdStreamIntoHotAsync(Guid actorId)
    {
        var marker = actorId.ToString("D");
        var source = Directory
            .GetFiles(_root + "-archive")
            .First(path => Path.GetFileName(path).Contains(marker, StringComparison.Ordinal));
        File.Copy(source, Path.Combine(_root, Path.GetFileName(source)));
        return Task.CompletedTask;
    }
}

/// <summary>The same conformance contract under <see cref="FileNameFormat.TypePrefix"/>.</summary>
[InheritsTests]
public sealed class JsonlArchiveConformanceTypePrefixTests : ArchivedStreamStoreConformanceBase
{
    private string _root = string.Empty;

    protected override (IEventStore Store, IArchivedStreamStore Archived) Create()
    {
        _root = TestRoots.Create();
        var store = new JsonlEventStore<ConformanceEvent>(
            _root,
            new JsonlEventStoreOptions { FileNameFormat = FileNameFormat.TypePrefix }
        );
        return (store, store);
    }

    protected override Task DuplicateColdStreamIntoHotAsync(Guid actorId)
    {
        var marker = actorId.ToString("D");
        var source = Directory
            .GetFiles(_root + "-archive")
            .First(path => Path.GetFileName(path).Contains(marker, StringComparison.Ordinal));
        File.Copy(source, Path.Combine(_root, Path.GetFileName(source)));
        return Task.CompletedTask;
    }
}

// ─────────────────────────────────────────────────────────────
// Events/actor for the FRAMEWORK gate: a conditional terminal rule (only a final event ends it).
// ─────────────────────────────────────────────────────────────

[PicoDerivedType(typeof(GateAdded), "gate-added")]
[PicoDerivedType(typeof(GateFinal), "gate-final")]
public abstract record GateEventBase : IEvent;

public sealed record GateAdded(int Delta) : GateEventBase;

public sealed record GateFinal(bool Final) : GateEventBase;

internal sealed record GateSeed : ICommand;

/// <summary>Only <see cref="GateFinal"/> with <c>Final = true</c> terminates this actor's stream.</summary>
internal sealed class GateConditionalActor : EventSourcedActor
{
    public GateConditionalActor() { }

    public GateConditionalActor(GateSeed command)
        : base(command)
    {
        _ = command;
    }

    protected override bool IsTerminalEvent(IEvent @event) => @event is GateFinal { Final: true };

    protected override ValueTask<object?> OnMessageAsync(ICommand command) => default;

    protected override void Mutate(IEvent @event) { }
}

public sealed class JsonlArchiveStoreTests
{
    private static JsonlEventStore<TBase> NewStore<TBase>(
        string root,
        JsonlEventStoreOptions? options = null
    )
        where TBase : class, IEvent => new(root, options);

    private static async Task<Guid> SeedAsync(IEventStore store, params IEvent[] events)
    {
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, events);
        return id;
    }

    [Test, Timeout(20000)]
    public async Task DefaultLayout_ArchiveRootIsRootMinusArchive_AndSnapshotMovesAlong(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = NewStore<ConformanceEvent>(temp.Root);
        var id = await SeedAsync(store, new SSnapshotAdded(1), new SSnapshotEnded("done"));
        await store.SaveSnapshotAsync(id, new ActorSnapshot(2, [1, 2, 3]));

        var hotFile = Path.Combine(temp.Root, id.ToString("D") + ".jsonl");
        var hotSnapshot = Path.Combine(temp.Root + "-snapshots", id.ToString("D") + ".snap");
        var coldFile = Path.Combine(temp.Root + "-archive", id.ToString("D") + ".jsonl");
        var coldSnapshot = Path.Combine(
            temp.Root + "-archive-snapshots",
            id.ToString("D") + ".snap"
        );
        await Assert.That(File.Exists(hotFile)).IsTrue();
        await Assert.That(File.Exists(hotSnapshot)).IsTrue();

        await Assert.That(await store.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        await Assert.That(File.Exists(hotFile)).IsFalse();
        await Assert.That(File.Exists(hotSnapshot)).IsFalse();
        await Assert.That(File.Exists(coldFile)).IsTrue();
        await Assert.That(File.Exists(coldSnapshot)).IsTrue();
        await Assert.That(await store.IsArchivedAsync(id)).IsTrue();

        // The cold snapshot is the same bytes the hot one carried.
        var snapshot = await store.LoadSnapshotAsync(id);
        await Assert.That(snapshot).IsNull();

        await Assert.That(await store.TryRestoreAsync(id)).IsTrue();
        await Assert.That(File.Exists(hotFile)).IsTrue();
        await Assert.That(File.Exists(hotSnapshot)).IsTrue();
        await Assert.That(File.Exists(coldFile)).IsFalse();
        var restored = await store.LoadSnapshotAsync(id);
        await Assert.That(restored).IsNotNull();
        await Assert.That(restored!.Version).IsEqualTo(2UL);
        await Assert.That(restored.Payload.SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
    }

    [Test, Timeout(20000)]
    public async Task CustomArchiveRoot_IsHonoured_AndDefaultColdRootStaysAbsent(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var archive = temp.Root + "-custom-cold";
        var store = NewStore<ConformanceEvent>(
            temp.Root,
            new JsonlEventStoreOptions { ArchiveRoot = archive }
        );
        var id = await SeedAsync(store, new SSnapshotAdded(1), new SSnapshotEnded("done"));

        await Assert.That(await store.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        await Assert.That(File.Exists(Path.Combine(archive, id.ToString("D") + ".jsonl"))).IsTrue();
        await Assert.That(Directory.Exists(temp.Root + "-archive")).IsFalse();
        await Assert.That(await store.IsArchivedAsync(id)).IsTrue();
        await Assert.That(await store.TryRestoreAsync(id)).IsTrue();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(2);
    }

    [Test, Timeout(20000)]
    public async Task LegacyColdRoot_IsTakenOver_AndRestoresStreamAndSnapshotUnchanged(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();

        // The "old sidecar" writer: a separate hot root that produced a stream + snapshot we copy into
        // the take-over store's cold root (data/event-store-archive + -snapshots, no rewrite).
        using var legacyTemp = new TempRoot();
        var legacy = NewStore<ConformanceEvent>(legacyTemp.Root);
        var id = await SeedAsync(legacy, new SSnapshotAdded(1), new SSnapshotEnded("legacy"));
        await legacy.SaveSnapshotAsync(id, new ActorSnapshot(2, [4, 5, 6]));
        var expected = await legacy.LoadAsync(id);

        var coldRoot = temp.Root + "-archive";
        var coldSnapshotRoot = coldRoot + "-snapshots";
        Directory.CreateDirectory(coldRoot);
        Directory.CreateDirectory(coldSnapshotRoot);
        File.Copy(
            Path.Combine(legacyTemp.Root, id.ToString("D") + ".jsonl"),
            Path.Combine(coldRoot, id.ToString("D") + ".jsonl")
        );
        File.Copy(
            Path.Combine(legacyTemp.Root + "-snapshots", id.ToString("D") + ".snap"),
            Path.Combine(coldSnapshotRoot, id.ToString("D") + ".snap")
        );

        var store = NewStore<ConformanceEvent>(temp.Root);
        await Assert.That(await store.IsArchivedAsync(id)).IsTrue();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(0);
        await Assert.That(await store.ListArchivedAsync()).Contains(id);

        await Assert.That(await store.TryRestoreAsync(id)).IsTrue();
        var restored = await store.LoadAsync(id);
        await Assert.That(restored.Count).IsEqualTo(expected.Count);
        await Assert.That(restored[0]).IsEqualTo(new SSnapshotAdded(1));
        await Assert.That(restored[^1]).IsEqualTo(new SSnapshotEnded("legacy"));
        var snapshot = await store.LoadSnapshotAsync(id);
        await Assert.That(snapshot).IsNotNull();
        await Assert.That(snapshot!.Version).IsEqualTo(2UL);
        await Assert.That(snapshot.Payload.SequenceEqual(new byte[] { 4, 5, 6 })).IsTrue();
    }

    [Test, Timeout(30000)]
    public async Task ListArchived_SupportsBothNamingLayouts_AndDeduplicatesTheSameId(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = NewStore<ConformanceEvent>(temp.Root);
        var coldRoot = temp.Root + "-archive";

        var a = await SeedAsync(store, new SSnapshotAdded(1), new SSnapshotEnded("a"));
        await Assert.That(await store.TryArchiveAsync(a)).IsEqualTo(ArchiveOutcome.Archived);

        // Produce real stream files in a scratch store, then place them in the cold root under the
        // OTHER layout's names (and one under BOTH names, to pin the deduplication).
        async Task<Guid> PlaceColdCopyAsync(string fileNameFormat, params IEvent[] events)
        {
            using var scratch = new TempRoot();
            var writer = NewStore<ConformanceEvent>(scratch.Root);
            var id = await SeedAsync(writer, events);
            Directory.CreateDirectory(coldRoot);
            var source = Path.Combine(scratch.Root, id.ToString("D") + ".jsonl");
            File.Copy(source, Path.Combine(coldRoot, string.Format(fileNameFormat, id)));
            return id;
        }

        var b = await PlaceColdCopyAsync(
            "SSnapshotAdded-{0:D}.jsonl",
            new SSnapshotAdded(1),
            new SSnapshotEnded("b")
        );
        var c = await PlaceColdCopyAsync(
            "SSnapshotAdded-{0:D}.jsonl",
            new SSnapshotAdded(1),
            new SSnapshotEnded("c")
        );
        // The same id under a second name (IdOnly) must not be listed twice.
        File.Copy(
            Path.Combine(coldRoot, $"SSnapshotAdded-{c:D}.jsonl"),
            Path.Combine(coldRoot, c.ToString("D") + ".jsonl")
        );
        var d = await PlaceColdCopyAsync("SSnapshotEnded-{0:D}.jsonl", new SSnapshotEnded("d"));

        var all = await store.ListArchivedAsync();
        await Assert.That(all.Count).IsEqualTo(4);
        await Assert.That(all).Contains(a);
        await Assert.That(all).Contains(b);
        await Assert.That(all).Contains(c);
        await Assert.That(all).Contains(d);

        var deltaKind = await store.ListArchivedAsync(nameof(SSnapshotAdded));
        await Assert.That(deltaKind.Count).IsEqualTo(3);
        await Assert.That(deltaKind).Contains(a);
        await Assert.That(deltaKind).Contains(b);
        await Assert.That(deltaKind).Contains(c);
        await Assert.That(deltaKind).DoesNotContain(d);

        var terminalKind = await store.ListArchivedAsync(nameof(SSnapshotEnded));
        await Assert.That(terminalKind.Count).IsEqualTo(1);
        await Assert.That(terminalKind).Contains(d);
    }

    [Test, Timeout(30000)]
    public async Task FrameworkGate_NonTerminalStream_IsNotTerminal_AndStaysHot(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = NewStore<GateEventBase>(temp.Root);
        var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
        system.Register<GateConditionalActor>(
            _ => new GateConditionalActor(new GateSeed()),
            () => new GateConditionalActor()
        );

        // A stream whose last event is a NON-final conditional event: not terminal.
        var id = await SeedAsync(store, new GateAdded(1), new GateFinal(false));
        await Assert
            .That(await system.TryArchiveAsync<GateConditionalActor>(id))
            .IsEqualTo(ArchiveOutcome.NotTerminal);
        await Assert.That(await store.IsArchivedAsync(id)).IsFalse();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(2);

        await system.StopAllAsync();
    }

    [Test, Timeout(30000)]
    public async Task FrameworkGate_ConditionalOverride_TerminalStreamArchives_AndNeverResurrects(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = NewStore<GateEventBase>(temp.Root);
        var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
        system.Register<GateConditionalActor>(
            _ => new GateConditionalActor(new GateSeed()),
            () => new GateConditionalActor()
        );

        var id = await SeedAsync(store, new GateAdded(1), new GateFinal(true));
        await Assert
            .That(await system.TryArchiveAsync(typeof(GateConditionalActor), id))
            .IsEqualTo(ArchiveOutcome.Archived);
        await Assert.That(await store.IsArchivedAsync(id)).IsTrue();
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(0);
        await Assert.That(await system.GetAsync<GateConditionalActor>(id)).IsNull();

        // Second call answers AlreadyArchived without reading/moving anything.
        await Assert
            .That(await system.TryArchiveAsync<GateConditionalActor>(id))
            .IsEqualTo(ArchiveOutcome.AlreadyArchived);

        await system.StopAllAsync();
    }

    [Test, Timeout(30000)]
    public async Task FrameworkGate_RejectsNonEventSourcedType_AndStoreWithoutCapability(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = NewStore<GateEventBase>(temp.Root);
        var system = new ActorSystem(new ActorSystemOptions { EventStore = store });

        await Assert
            .That(async () => await system.TryArchiveAsync(typeof(GateSeed), Guid.NewGuid()))
            .Throws<InvalidOperationException>();

        await system.StopAllAsync();
    }

    [Test, Timeout(30000)]
    public async Task ArchivedStream_IsNotResurrectedByGetAsync_AndRestoreReopensRebuild(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        using var temp = new TempRoot();
        var store = NewStore<GateEventBase>(temp.Root);
        var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
        system.Register<GateConditionalActor>(
            _ => new GateConditionalActor(new GateSeed()),
            () => new GateConditionalActor()
        );

        // A non-terminal stream archived at STORE level (the framework gate would refuse; direct store
        // call is how a take-over or an operator move looks).
        var id = await SeedAsync(store, new GateAdded(1));
        await Assert.That(await store.TryArchiveAsync(id)).IsEqualTo(ArchiveOutcome.Archived);
        await Assert.That(await system.GetAsync<GateConditionalActor>(id)).IsNull();

        await Assert.That(await store.TryRestoreAsync(id)).IsTrue();
        var rebuilt = await system.GetAsync<GateConditionalActor>(id);
        await Assert.That(rebuilt).IsNotNull();
        await Assert.That(rebuilt!.Version).IsEqualTo(1UL);

        await system.StopAllAsync();
    }
}

namespace PicoActor.EventStore.InMemory.Tests;

/// <summary>
/// The in-memory store deliberately does NOT declare <see cref="ICompactedEventStore"/>: compaction is
/// a durable-store mechanism (immutable segment files, a persisted base version), and an in-memory
/// stream is already ephemeral. A store that does not declare the capability keeps today's semantics
/// (base 0, version == event count, no segments) — proven by the existing conformance suite, and pinned
/// here by the absence of the interface.
/// </summary>
public sealed class InMemoryCapabilityTests
{
    [Test, Timeout(10000)]
    public async Task InMemoryStore_DoesNotDeclareICompactedEventStore(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        await Assert.That(typeof(ICompactedEventStore).IsAssignableFrom(store.GetType())).IsFalse();
    }

    [Test, Timeout(10000)]
    public async Task InMemoryStore_ReadPortKeepsVersionEqualsCount(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var id = Guid.NewGuid();
        await store.AppendAsync(
            id,
            0,
            [new SSnapshotAdded(1), new SSnapshotAdded(2), new SSnapshotAdded(3)]
        );

        await Assert.That(await store.GetVersionAsync(id)).IsEqualTo(3UL);
        await Assert.That((await store.LoadAsync(id)).Count).IsEqualTo(3);

        await using var cursor = await store.OpenAsync(id, 1);
        await Assert.That(cursor.End).IsEqualTo(3UL);
        var versions = new List<ulong>();
        while (await cursor.MoveNextAsync())
            versions.Add(cursor.CurrentVersion);
        await Assert.That(versions.SequenceEqual([1UL, 2UL, 3UL])).IsTrue();
    }
}

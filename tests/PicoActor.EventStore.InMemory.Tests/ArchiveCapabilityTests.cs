namespace PicoActor.EventStore.InMemory.Tests;

/// <summary>
/// The in-memory store deliberately does NOT declare the archive capability: archiving is a durable
/// store concern (a move between root directories), and everything in memory is already ephemeral.
/// A store that does not declare it keeps today's semantics — an absent stream reads as absent.
/// </summary>
public sealed class ArchiveCapabilityTests
{
    [Test, Timeout(10000)]
    public async Task InMemoryStore_DoesNotDeclareIArchivedStreamStore(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        await Assert.That(typeof(IArchivedStreamStore).IsAssignableFrom(store.GetType())).IsFalse();
    }
}

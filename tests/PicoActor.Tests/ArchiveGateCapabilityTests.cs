namespace PicoActor.Tests;

/// <summary>
/// The framework archive gate refuses to guess: a store that does not declare
/// <see cref="IArchivedStreamStore"/> cannot archive, and saying so loudly beats a silent no-op.
/// </summary>
public sealed class ArchiveGateCapabilityTests
{
    [Test, Timeout(20000)]
    public async Task TryArchive_Throws_WhenTheStoreDoesNotDeclareTheArchiveCapability(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
        system.Register<TermCounter>(_ => new TermCounter(new TermSeed()), () => new TermCounter());

        var actor = await system.CreateAsync<TermCounter>(new TermSeed());
        await Assert
            .That(async () => await system.TryArchiveAsync<TermCounter>(actor.Id))
            .Throws<InvalidOperationException>();

        await system.StopAsync(actor.Id);
        await system.StopAllAsync();
    }
}

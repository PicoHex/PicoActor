namespace PicoActor.EventStore.InMemory.Tests;

/// <summary>
/// The bundled in-memory store declares the tail / range read capability too: the same semantics
/// the JSONL store gives (absent stream → null, existing empty → End 0, bad arguments throw, a
/// range past the end / inverted is empty), answered from the stream's own list under the
/// per-actor gate.
/// </summary>
public sealed class InMemoryTailReaderTests
{
    private static IReadOnlyList<IEvent> Events(int from, int count) =>
        Enumerable.Range(from, count).Select(i => (IEvent)new ProbeCreated(i)).ToList();

    private static int SeqAt(IReadOnlyList<IEvent> events, int index) =>
        ((ProbeCreated)events[index]).Seq;

    [Test, Timeout(20000)]
    public async Task Tail_ReadsTheLastEvents_AndReportsTheStreamLength(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();

        // an absent stream answers null
        await Assert.That(await store.ReadTailAsync(Guid.CreateVersion7(), 3)).IsNull();

        var id = Guid.CreateVersion7();
        await store.AppendAsync(id, 0, Events(1, 10));

        var tail = await store.ReadTailAsync(id, 3);
        await Assert.That(tail).IsNotNull();
        await Assert.That(tail!.End).IsEqualTo(10UL);
        await Assert.That(tail.Events.Count).IsEqualTo(3);
        await Assert.That(SeqAt(tail.Events, 0)).IsEqualTo(8);
        await Assert.That(SeqAt(tail.Events, 2)).IsEqualTo(10);

        var whole = await store.ReadTailAsync(id, 100);
        await Assert.That(whole!.End).IsEqualTo(10UL);
        await Assert.That(whole.Events.Count).IsEqualTo(10);
        await Assert.That(SeqAt(whole.Events, 0)).IsEqualTo(1);

        Exception? badMax = null;
        try
        {
            await store.ReadTailAsync(id, 0);
        }
        catch (Exception ex)
        {
            badMax = ex;
        }
        await Assert.That(badMax is ArgumentOutOfRangeException).IsTrue();
    }

    [Test, Timeout(20000)]
    public async Task Range_ReadsTheRequestedVersions_ClipsAtTheEnd_AndGuardsBadArguments(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();

        await Assert.That(await store.ReadRangeAsync(Guid.CreateVersion7(), 1, 3)).IsNull();

        var id = Guid.CreateVersion7();
        await store.AppendAsync(id, 0, Events(1, 10));

        var range = await store.ReadRangeAsync(id, 3, 5);
        await Assert.That(range).IsNotNull();
        await Assert.That(range!.End).IsEqualTo(10UL);
        await Assert.That(range.Events.Count).IsEqualTo(3);
        await Assert.That(SeqAt(range.Events, 0)).IsEqualTo(3);
        await Assert.That(SeqAt(range.Events, 2)).IsEqualTo(5);

        var clipped = await store.ReadRangeAsync(id, 8, 100);
        await Assert.That(clipped!.End).IsEqualTo(10UL);
        await Assert.That(clipped.Events.Count).IsEqualTo(3);
        await Assert.That(SeqAt(clipped.Events, 2)).IsEqualTo(10);

        var past = await store.ReadRangeAsync(id, 11, 100);
        await Assert.That(past!.End).IsEqualTo(10UL);
        await Assert.That(past.Events.Count).IsEqualTo(0);

        var inverted = await store.ReadRangeAsync(id, 5, 3);
        await Assert.That(inverted!.Events.Count).IsEqualTo(0);

        Exception? zeroVersion = null;
        try
        {
            await store.ReadRangeAsync(id, 0, 3);
        }
        catch (Exception ex)
        {
            zeroVersion = ex;
        }
        await Assert.That(zeroVersion is ArgumentOutOfRangeException).IsTrue();
    }
}

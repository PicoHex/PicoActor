namespace PicoActor.Tests;

// ═══════════════════════════════════════════════════════════
// Event-sourced terminal state (ITerminalEvent / EventSourcedActor.IsTerminalEvent).
//
// "Terminal" is a technical state, not only a business one: once an aggregate's stream has
// reached its terminal event, no further command may run (it would append past the end), no
// further event may be raised, the actor auto-stops and a rebuild of the stream never resurrects
// it. The DOMAIN declares which event is terminal (the marker interface, or an override for a
// conditional rule); the framework owns the mechanism.
// ═══════════════════════════════════════════════════════════

internal sealed record TermSeed : ICommand;

internal sealed record TermFinish : ICommand;

internal sealed record TermFinishGated(
    TaskCompletionSource<bool> Entered,
    TaskCompletionSource<bool> Release
) : ICommand;

internal sealed record TermProbe : ICommand;

internal sealed record TermBoom : ICommand;

internal sealed record TermConditional(bool Final) : ICommand;

internal sealed record TermAdded(int Delta) : IEvent;

internal sealed record TermEnded : IEvent, ITerminalEvent;

internal sealed record TermCondEvent(bool Final) : IEvent;

/// <summary>Counter aggregate whose terminal event carries the marker interface.</summary>
internal sealed class TermCounter : EventSourcedActor
{
    private int _value;

    public TermCounter(TermSeed cmd)
        : base(cmd)
    {
        RaiseEvent(new TermAdded(1));
    }

    public TermCounter() { }

    public int Value => _value;

    /// <summary>The snapshot payload this instance would produce (state after the applied events).</summary>
    public byte[] SnapshotBytes() => TakeSnapshot() ?? [];

    protected override async ValueTask<object?> OnMessageAsync(ICommand command)
    {
        switch (command)
        {
            case TermFinish:
                RaiseEvent(new TermEnded());
                return default;
            case TermFinishGated gated:
                gated.Entered.TrySetResult(true);
                await gated.Release.Task.ConfigureAwait(false);
                RaiseEvent(new TermEnded());
                return default;
            case TermProbe:
                return _value;
            case TermBoom:
                RaiseEvent(new TermEnded());
                RaiseEvent(new TermAdded(2)); // AFTER the terminal event: must be refused
                return default;
        }
        return default;
    }

    protected override void Mutate(IEvent @event)
    {
        if (@event is TermAdded e)
            _value += e.Delta;
    }

    protected override byte[]? TakeSnapshot() => BitConverter.GetBytes(_value);

    protected override void RestoreSnapshot(ulong version, ReadOnlySpan<byte> payload) =>
        _value = BitConverter.ToInt32(payload);
}

/// <summary>Counter whose terminal event is CONDITIONAL — only a final one terminates the stream.</summary>
internal sealed class TermConditionalActor : EventSourcedActor
{
    private int _value;

    public TermConditionalActor(TermSeed cmd)
        : base(cmd) { }

    public TermConditionalActor() { }

    protected override bool IsTerminalEvent(IEvent @event) =>
        @event is TermCondEvent { Final: true };

    protected override ValueTask<object?> OnMessageAsync(ICommand command)
    {
        if (command is TermConditional c)
            RaiseEvent(new TermCondEvent(c.Final));
        return default;
    }

    protected override void Mutate(IEvent @event)
    {
        if (@event is TermCondEvent)
            _value++;
    }
}

/// <summary>Its CREATION command raises the terminal event: the stream is over at creation.</summary>
internal sealed class TermAtCreateActor : EventSourcedActor
{
    public TermAtCreateActor(TermSeed cmd)
        : base(cmd)
    {
        RaiseEvent(new TermEnded());
    }

    public TermAtCreateActor() { }

    protected override ValueTask<object?> OnMessageAsync(ICommand command) => default;

    protected override void Mutate(IEvent @event) { }
}

public sealed class TerminalEventTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    private static ActorSystem NewSystem(
        InMemoryEventStore store,
        int? snapshotEveryNEvents = null
    ) =>
        new(
            new ActorSystemOptions
            {
                EventStore = store,
                SnapshotEveryNEvents = snapshotEveryNEvents,
            }
        );

    private static void RegisterCounter(ActorSystem system) =>
        system.Register<TermCounter>(_ => new TermCounter(new TermSeed()), () => new TermCounter());

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow + Wait;
        while (DateTime.UtcNow < deadline)
        {
            if (await condition().ConfigureAwait(false))
                return;
            await Task.Delay(20).ConfigureAwait(false);
        }
        throw new TimeoutException("condition was not met in time");
    }

    // ─────────────────────────────────────────────────────────────
    // I2 — refusal, auto-stop, no resurrection
    // ─────────────────────────────────────────────────────────────

    [Test, Timeout(20000)]
    public async Task TerminalEvent_RefusesTheCommandQueuedBehindIt_Stops_AndIsNotResurrected(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        RegisterCounter(system);

        var actor = await system.CreateAsync<TermCounter>(new TermSeed());
        await Assert.That(actor.IsTerminal).IsFalse();

        // The command behind the terminal one is already IN THE MAILBOX when the terminal batch
        // runs: it must be refused by the guard ("already terminated."), not dispatched.
        var entered = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var finish = system
            .AskAsync<object?>(actor.Id, new TermFinishGated(entered, release))
            .AsTask();
        await entered.Task.WaitAsync(Wait);
        var queuedBehind = system.AskAsync<object?>(actor.Id, new TermProbe()).AsTask();
        release.TrySetResult(true);

        await finish.WaitAsync(Wait);

        var refusal = await Assert
            .That(async () => await queuedBehind)
            .Throws<InvalidOperationException>();
        await Assert.That(refusal!.Message).Contains("already terminated.");
        await Assert.That(refusal.Message).Contains("Actor ");

        // the terminal event is the LAST event of the stream — nothing was appended after it
        var events = await store.LoadAsync(actor.Id);
        await Assert.That(events.Count).IsEqualTo(2);
        await Assert.That(events[1]).IsTypeOf<TermEnded>();

        // auto-stop: the actor left the registry, and the instance knows it is terminal
        await WaitUntilAsync(async () => await system.GetAsync<TermCounter>(actor.Id) is null);
        await Assert.That(actor.IsTerminal).IsTrue();

        // after the stop the id behaves like an unknown one
        await Assert
            .That(async () => await system.AskAsync<object?>(actor.Id, new TermProbe()))
            .Throws<KeyNotFoundException>();
        await Assert
            .That(() => system.Send(actor.Id, new TermProbe()))
            .Throws<KeyNotFoundException>();

        // NO RESURRECTION: a fresh system over the same store rebuilds nothing from that stream
        var restarted = NewSystem(store);
        RegisterCounter(restarted);
        await Assert.That(await restarted.GetAsync<TermCounter>(actor.Id)).IsNull();
        await Assert.That(await restarted.GetAsync<TermCounter>(actor.Id)).IsNull(); // idempotent

        await restarted.StopAllAsync();
        await system.StopAllAsync();
    }

    [Test, Timeout(20000)]
    public async Task ConditionalPredicate_TerminatesOnlyWhenTheRuleHolds(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        system.Register<TermConditionalActor>(
            _ => new TermConditionalActor(new TermSeed()),
            () => new TermConditionalActor()
        );

        var actor = await system.CreateAsync<TermConditionalActor>(new TermSeed());

        // a non-final conditional event is NOT terminal: the actor keeps living and answering
        await system.AskAsync<object?>(actor.Id, new TermConditional(false));
        await Assert.That(actor.IsTerminal).IsFalse();
        await Assert.That(await system.GetAsync<TermConditionalActor>(actor.Id)).IsNotNull();
        await Assert.That((await store.LoadAsync(actor.Id)).Count).IsEqualTo(1);

        // the final one is
        await system.AskAsync<object?>(actor.Id, new TermConditional(true));
        await WaitUntilAsync(async () =>
            await system.GetAsync<TermConditionalActor>(actor.Id) is null
        );
        await Assert.That(actor.IsTerminal).IsTrue();

        var restarted = NewSystem(store);
        restarted.Register<TermConditionalActor>(
            _ => new TermConditionalActor(new TermSeed()),
            () => new TermConditionalActor()
        );
        await Assert.That(await restarted.GetAsync<TermConditionalActor>(actor.Id)).IsNull();

        await restarted.StopAllAsync();
        await system.StopAllAsync();
    }

    // ─────────────────────────────────────────────────────────────
    // I1 — the terminal event must be the stream's LAST event
    // ─────────────────────────────────────────────────────────────

    [Test, Timeout(20000)]
    public async Task RaisingAnEventAfterATerminalEventInTheSameBatch_Throws_AndPersistsNothing(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        RegisterCounter(system);

        var actor = await system.CreateAsync<TermCounter>(new TermSeed());

        var failure = await Assert
            .That(async () => await system.AskAsync<object?>(actor.Id, new TermBoom()))
            .Throws<InvalidOperationException>();
        await Assert
            .That(failure!.Message)
            .Contains("terminal event must be the last event of its stream");

        // the dispatch rolled back: the terminal event it staged is gone and nothing persisted
        var events = await store.LoadAsync(actor.Id);
        await Assert.That(events.Count).IsEqualTo(1);
        await Assert.That(events[0]).IsTypeOf<TermAdded>();

        // the actor is NOT terminal (the flag followed the rolled-back batch) and keeps working
        await Assert.That(actor.IsTerminal).IsFalse();
        await Assert.That(await system.GetAsync<TermCounter>(actor.Id)).IsNotNull();
        await Assert.That(await system.AskAsync<int>(actor.Id, new TermProbe())).IsEqualTo(1);

        // ... and a clean terminal command still ends the stream afterwards
        await system.AskAsync<object?>(actor.Id, new TermFinish());
        await WaitUntilAsync(async () => await system.GetAsync<TermCounter>(actor.Id) is null);
        await Assert.That((await store.LoadAsync(actor.Id)).Count).IsEqualTo(2);

        await system.StopAllAsync();
    }

    // ─────────────────────────────────────────────────────────────
    // I4 — terminal at creation
    // ─────────────────────────────────────────────────────────────

    [Test, Timeout(20000)]
    public async Task CreationCommandRaisesTheTerminalEvent_CreateAsyncAnswersTheInstance_GetAsyncIsNull(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        system.Register<TermAtCreateActor>(
            _ => new TermAtCreateActor(new TermSeed()),
            () => new TermAtCreateActor()
        );

        var actor = await system.CreateAsync<TermAtCreateActor>(new TermSeed());

        await Assert.That(actor).IsNotNull();
        await Assert.That(actor.Id).IsNotEqualTo(Guid.Empty);
        await Assert.That(actor.IsTerminal).IsTrue();

        var events = await store.LoadAsync(actor.Id);
        await Assert.That(events.Count).IsEqualTo(1);
        await Assert.That(events[0]).IsTypeOf<TermEnded>();

        // unregistered BY DESIGN: lookups miss, commands behave like an unknown id
        await Assert.That(await system.GetAsync<TermAtCreateActor>(actor.Id)).IsNull();
        await Assert
            .That(() => system.Send(actor.Id, new TermSeed()))
            .Throws<KeyNotFoundException>();

        var restarted = NewSystem(store);
        restarted.Register<TermAtCreateActor>(
            _ => new TermAtCreateActor(new TermSeed()),
            () => new TermAtCreateActor()
        );
        await Assert.That(await restarted.GetAsync<TermAtCreateActor>(actor.Id)).IsNull();

        await restarted.StopAllAsync();
        await system.StopAllAsync();
    }

    // ─────────────────────────────────────────────────────────────
    // I3 — snapshot interplay: a terminal flush writes no snapshot, and a snapshot covering
    // the terminal event cannot resurrect the actor (the tail check)
    // ─────────────────────────────────────────────────────────────

    [Test, Timeout(20000)]
    public async Task TerminalFlush_WritesNoSnapshot(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store, snapshotEveryNEvents: 1);
        RegisterCounter(system);

        var actor = await system.CreateAsync<TermCounter>(new TermSeed());

        // threshold 1: the creation flush (v1) saved a snapshot
        var first = await store.LoadSnapshotAsync(actor.Id);
        await Assert.That(first).IsNotNull();
        await Assert.That(first!.Version).IsEqualTo(1UL);

        // the terminal flush would also hit threshold 1, but a terminal flush never snapshots:
        // a snapshot whose version covers the terminal event would let a rebuild restore PAST it
        await system.AskAsync<object?>(actor.Id, new TermFinish());

        var last = await store.LoadSnapshotAsync(actor.Id);
        await Assert.That(last!.Version).IsEqualTo(1UL); // still the v1 snapshot, never v2
        await Assert.That((await store.LoadAsync(actor.Id)).Count).IsEqualTo(2);

        await system.StopAllAsync();
    }

    [Test, Timeout(20000)]
    public async Task SnapshotThatCoversTheTerminalEvent_DoesNotResurrectTheActor(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        RegisterCounter(system);

        var actor = await system.CreateAsync<TermCounter>(new TermSeed()); // v1
        await system.AskAsync<object?>(actor.Id, new TermFinish()); // v2 = terminal
        await WaitUntilAsync(async () => await system.GetAsync<TermCounter>(actor.Id) is null);

        // A snapshot AT the terminal version — the shape a pre-feature snapshot (or another
        // writer) can leave behind. A rebuild restoring it sees NO event after v2, so the replay
        // alone would resurrect the actor; the LAST EVENT of the stream decides instead.
        await store.SaveSnapshotAsync(actor.Id, new ActorSnapshot(2, actor.SnapshotBytes()));
        var saved = await store.LoadSnapshotAsync(actor.Id);
        await Assert.That(saved!.Version).IsEqualTo(2UL);

        var restarted = NewSystem(store);
        RegisterCounter(restarted);

        await Assert.That(await restarted.GetAsync<TermCounter>(actor.Id)).IsNull();

        await restarted.StopAllAsync();
        await system.StopAllAsync();
    }

    // ─────────────────────────────────────────────────────────────
    // I7 — the application-facing predicate (IActorSystem.IsTerminalEvent): same authority as
    // the rebuild, BOTH declaration forms, no actor materialization / stream I/O.
    // ─────────────────────────────────────────────────────────────

    [Test, Timeout(20000)]
    public async Task PublicPredicate_StaticMarker_IsTerminal_OnlyForTheMarkerEvent(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        RegisterCounter(system);

        await Assert.That(system.IsTerminalEvent<TermCounter>(new TermEnded())).IsTrue();
        await Assert.That(system.IsTerminalEvent(typeof(TermCounter), new TermEnded())).IsTrue();
        await Assert.That(system.IsTerminalEvent<TermCounter>(new TermAdded(1))).IsFalse();
        await Assert.That(system.IsTerminalEvent(typeof(TermCounter), new TermAdded(1))).IsFalse();

        await system.StopAllAsync();
    }

    [Test, Timeout(20000)]
    public async Task PublicPredicate_ConditionalOverride_MatchesTheActorRule(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        system.Register<TermConditionalActor>(
            _ => new TermConditionalActor(new TermSeed()),
            () => new TermConditionalActor()
        );

        await Assert
            .That(system.IsTerminalEvent<TermConditionalActor>(new TermCondEvent(true)))
            .IsTrue();
        await Assert
            .That(system.IsTerminalEvent<TermConditionalActor>(new TermCondEvent(false)))
            .IsFalse();
        await Assert.That(system.IsTerminalEvent<TermConditionalActor>(new TermAdded(1))).IsFalse();
        await Assert
            .That(system.IsTerminalEvent(typeof(TermConditionalActor), new TermCondEvent(true)))
            .IsTrue();

        await system.StopAllAsync();
    }

    [Test, Timeout(20000)]
    public async Task PublicPredicate_AgreesWithTheRebuildJudgment_ForStaticAndConditionalStreams(
        CancellationToken cancellationToken = default
    )
    {
        _ = cancellationToken;
        var store = new InMemoryEventStore();
        var system = NewSystem(store);
        RegisterCounter(system);
        system.Register<TermConditionalActor>(
            _ => new TermConditionalActor(new TermSeed()),
            () => new TermConditionalActor()
        );

        // Static marker stream: tail not terminal -> predicate false AND a fresh system
        // rebuilds a live actor (the framework agrees the stream is not over).
        var staticActor = await system.CreateAsync<TermCounter>(new TermSeed());
        var staticTail = await store.LoadAsync(staticActor.Id);
        await Assert.That(system.IsTerminalEvent<TermCounter>(staticTail[^1])).IsFalse();
        var staticLive = NewSystem(store);
        RegisterCounter(staticLive);
        await Assert.That(await staticLive.GetAsync<TermCounter>(staticActor.Id)).IsNotNull();
        await staticLive.StopAllAsync();

        // After the terminal event: predicate true AND a fresh system refuses to resurrect.
        await system.AskAsync<object?>(staticActor.Id, new TermFinish());
        await WaitUntilAsync(async () =>
            await system.GetAsync<TermCounter>(staticActor.Id) is null
        );
        var staticEnded = await store.LoadAsync(staticActor.Id);
        await Assert.That(system.IsTerminalEvent<TermCounter>(staticEnded[^1])).IsTrue();
        var staticDead = NewSystem(store);
        RegisterCounter(staticDead);
        await Assert.That(await staticDead.GetAsync<TermCounter>(staticActor.Id)).IsNull();
        await staticDead.StopAllAsync();

        // Conditional stream: non-final outcome -> predicate false AND live rebuild.
        var condActor = await system.CreateAsync<TermConditionalActor>(new TermSeed());
        await system.AskAsync<object?>(condActor.Id, new TermConditional(false));
        var condTail = await store.LoadAsync(condActor.Id);
        await Assert.That(system.IsTerminalEvent<TermConditionalActor>(condTail[^1])).IsFalse();
        var condLive = NewSystem(store);
        condLive.Register<TermConditionalActor>(
            _ => new TermConditionalActor(new TermSeed()),
            () => new TermConditionalActor()
        );
        await Assert.That(await condLive.GetAsync<TermConditionalActor>(condActor.Id)).IsNotNull();
        await condLive.StopAllAsync();

        // Final outcome -> predicate true AND no resurrection.
        await system.AskAsync<object?>(condActor.Id, new TermConditional(true));
        await WaitUntilAsync(async () =>
            await system.GetAsync<TermConditionalActor>(condActor.Id) is null
        );
        var condEnded = await store.LoadAsync(condActor.Id);
        await Assert.That(system.IsTerminalEvent<TermConditionalActor>(condEnded[^1])).IsTrue();
        var condDead = NewSystem(store);
        condDead.Register<TermConditionalActor>(
            _ => new TermConditionalActor(new TermSeed()),
            () => new TermConditionalActor()
        );
        await Assert.That(await condDead.GetAsync<TermConditionalActor>(condActor.Id)).IsNull();
        await condDead.StopAllAsync();

        await system.StopAllAsync();
    }
}

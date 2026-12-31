<p align="center"><img src="assets/picohex.svg" alt="PicoHex" width="120"></p>

# PicoActor

AOT-compatible, in-memory Actor framework with Event Sourcing for .NET.
Lightweight, zero-reflection, designed for agentic AI systems and
workflow orchestration. Runs under NativeAOT and trimming.

[![CI](https://github.com/PicoHex/PicoActor/actions/workflows/ci.yml/badge.svg)](https://github.com/PicoHex/PicoActor/actions/workflows/ci.yml)
[![NuGet](https://img.shields.io/nuget/v/PicoActor)](https://www.nuget.org/packages/PicoActor)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh.md) | [日本語](README.ja.md) | [Español](README.es.md) | [Português](README.pt.md) | [繁體中文](README.zh-tw.md) | [한국어](README.ko.md) | [Français](README.fr.md) | [Deutsch](README.de.md) | [Русский](README.ru.md)

---

## Computational Model

```
┌─────────────────────────────────────────────────┐
│                  ActorSystem                     │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐         │
│  │ Counter │  │  Agent  │  │ Session │  ...     │
│  │ (Actor) │  │ (Actor) │  │ (Actor) │         │
│  └────┬────┘  └────┬────┘  └────┬────┘         │
│       │            │            │               │
│       ▼            ▼            ▼               │
│  ┌─────────────────────────────────────────┐    │
│  │            IEventStore                   │    │
│  │   AppendAsync / LoadAsync               │    │
│  └─────────────────────────────────────────┘    │
└─────────────────────────────────────────────────┘
```

Each actor owns a **mailbox** (in-memory `Channel<Envelope>`), a **UUID v7**
identity, and a single-threaded consumption loop. Commands are delivered
via `Send` (fire-and-forget) or `AskAsync` (request-reply).

PicoActor is **message-driven**: every interaction is a message. Commands
(`ICommand`) are directed messages delivered through the mailbox (1:1,
optional response); domain events (`IEvent`) are broadcast messages
published through PicoMediator (1:N, no response). Events are messages too —
the cross-aggregate collaboration pattern is a single loop:
event → subscriber → translated command → mailbox. There is no other way to
interact with an actor.

Event-Sourced actors follow **Persist-then-Mutate**:
`OnMessageAsync → RaiseEvent → Persist to IEventStore → Mutate state`.
State is only mutated after successful persistence — the in-memory state
is always consistent with the event stream.

---

## Why PicoActor

| Concern | Existing Options | PicoActor |
|---------|:----------------:|:--------------:|
| AOT / Trimming | ❌ Akka.NET, Proto.Actor, Orleans all require reflection | ✅ Full NativeAOT support |
| Event Sourcing | ❌ Proto.Actor, Orleans lack built-in ES | ✅ Persist-then-Mutate, automatic rollback |
| Dependency Size | ❌ Akka.NET (8+ packages), Orleans (10+ packages) | ✅ 1 package — PicoActor (brings PicoActor.Abs plus the PicoDI/PicoLog/PicoMediator abstractions, including the PicoMediator runtime the generated bridge code needs); add PicoDI + PicoMediator.DI only for container wiring |
| DI Integration | ❌ Tied to Microsoft.Extensions.DI | ✅ Native PicoDI, zero-reflection resolution |
| netstandard2.0 | ⚠️ Akka.NET / Proto.Actor only | ❌ net11.0-only (PicoMediator runtime requires net11.0+) |
| Learning Curve | ❌ Steep — supervision trees, clustering, remoting | ✅ Minimal — actors + events + mailbox |

---

## Quick Start

```bash
dotnet add package PicoActor
dotnet add package PicoActor.EventStore.InMemory   # the store is its own package (v2026.9)
```

```csharp
using PicoActor;
using PicoActor.Abs;
using PicoActor.EventStore.InMemory;

// 1. Setup
var store = new InMemoryEventStore();
var system = new ActorSystem(new ActorSystemOptions { EventStore = store });

// 2. Register actor factories
system.Register<Counter>(
    createFactory: cmd => cmd switch
    {
        CreateCounter c => new Counter(c),
        _ => throw new InvalidOperationException()
    },
    rebuildFactory: () => new Counter()
);

// 3. Create, message, stop, rebuild
var counter = await system.CreateAsync<Counter>(new CreateCounter(42));
system.Send(counter.Id, new Increment(5));
var value = await system.AskAsync<int>(counter.Id, new GetValue());
await system.StopAsync(counter.Id);
var rebuilt = await system.GetAsync<Counter>(counter.Id);
```

---

## Module Details

### PicoActor.Abs — Core Abstractions

Targets `net11.0` (PicoMediator runtime + generated bridge code require net11.0+). Contains all
interfaces and base classes.

| Type | Role |
|------|------|
| `IActor` | Base interface — provides `Id` (UUID v7) |
| `IActorSystem` | Runtime contract — Register, CreateAsync, FindAggregateIds, GetAsync, Send, AskAsync, StopAsync, RequestStop, StopAllAsync, ExecuteSaga, ResumeInterruptedSagasAsync |
| `ICommand` | Marker interface for commands |
| `IEvent` | Marker interface for a **fact that happened** — the only type an event stream accepts (`IEvent : INotification`) |
| `INotification` | Anything broadcastable that is **not** promised to be a fact — progress, diagnostics, the transport envelope |
| `IMessage` | Root marker from PicoMediator: `ICommand` and `INotification` both derive from it |
| `IEventSourcedActor` | Optional interface — Version, ReplayEvents, CommitEvents |
| `IEventStore` | Persistence contract — AppendAsync (optimistic concurrency), LoadAsync, PeekFirstAsync |
| `Actor` | Abstract base — mailbox, consumption loop, SignalReady, StopAsync |
| `EventSourcedActor` | ES base — RaiseEvent, Mutate, Persist-then-Mutate pipeline |
| `SagaActor` | Finite-life ES coordinator — framework terminal events (SagaCompleted/SagaFailed), auto-stop, explicit batch recovery via ResumeInterruptedSagasAsync |
| `IDomainEventSubscriber<TEvent>` | Subscriber contract — typed envelope + `ICommandSender`; auto-registered by PicoActor.Gen (declare-and-subscribe) |
| `DomainEventEnvelope` / `DomainEventEnvelope<TEvent>` | Context envelope — `ActorId`, `Version`, `Event` (transport / typed delivery) |
| `ICommandSender` | Narrow command port for handlers — Send, AskAsync, ExecuteSaga |
| `Envelope` | Internal — wraps ICommand with optional TaskCompletionSource |
| `ActorOutputEvent` | Outbound notification — Type, Data, optional TurnId |
| `ConcurrencyException` | Thrown by IEventStore on version mismatch |

### PicoActor — Runtime

Targets `net11.0`, AOT-compatible.

| Type | Role |
|------|------|
| `ActorSystem` | Default `IActorSystem` — ConcurrentDictionary registry, factory registration, message routing |
| `InMemoryEventStore` | Moved to **`PicoActor.EventStore.InMemory`** (v2026.9) — in-memory store: per-stream lock, optimistic concurrency (ConcurrentDictionary-backed); register it with `AddPicoActorInMemoryStore()` |
| `ActorConfig` | Configuration POCO — bind from PicoCfg |
| `ActorSystemOptions` | Options — required EventStore, optional Logger, optional DomainEventPublisher; consumed by the `ActorSystem` constructor |
| `MediatorDomainEventPublisher` | Default `IDomainEventPublisher` — publishes `DomainEventEnvelope` per event with per-event isolation |
| `PicoActorDiExtensions` | `AddPicoActor()` extension method for PicoDI |

### Actor (Non-ES)

Inherit from `Actor` for pure in-memory operational actors.

```csharp
public sealed class EchoActor : Actor
{
    protected override ValueTask<object?> OnMessageAsync(ICommand command)
        => new ValueTask<object?>(command);
}
```

### Event-Sourced Actor

Inherit from `EventSourcedActor`. Override `OnMessageAsync` to call
`RaiseEvent`, and `Mutate` to apply state changes.

```csharp
public sealed class Counter : EventSourcedActor
{
    private int _value;

    public Counter(CreateCounter cmd) : base(cmd) { }
    public Counter() { }

    protected override ValueTask<object?> OnMessageAsync(ICommand command)
    {
        switch (command)
        {
            case Increment i:
                RaiseEvent(new CounterIncremented(i.Delta));
                break;
            case GetValue:
                return new ValueTask<object?>(_value);
        }
        return default;
    }

    protected override void Mutate(IEvent @event)
    {
        switch (@event)
        {
            case CounterIncremented e: _value += e.Delta; break;
        }
    }
}
```

### Snapshot Acceleration (opt-in)

For long streams, replaying every event on each rebuild is the recovery cost.
A snapshot is an opaque payload the actor saves every N persisted events, so a
rebuild restores it and replays only the tail. A snapshot itself truncates
nothing: at most one snapshot per aggregate is kept, and a missing, corrupt or
out-of-range snapshot falls back to a full replay. On a store that declares the
optional `ICompactedEventStore` capability an application may call
`TryCompactAsync` to archive the snapshot-covered prefix into immutable segments
(see «Stream Compaction» below); without that capability the event stream is
never truncated.

```csharp
public sealed class Counter : EventSourcedActor
{
    private int _value;

    // Payload = the state this actor needs to restore (encoding is your choice:
    // PicoActor has no serializer dependency). Return null to opt out.
    protected override byte[]? TakeSnapshot() => BitConverter.GetBytes(_value);

    // MUST be overridden whenever TakeSnapshot is: the framework restores the
    // payload and then replays only the events after `version`.
    protected override void RestoreSnapshot(ulong version, ReadOnlySpan<byte> payload) =>
        _value = BitConverter.ToInt32(payload);
}

var system = new ActorSystem(new ActorSystemOptions
{
    EventStore = store,               // must implement IEventStoreSnapshot
    SnapshotEveryNEvents = 1_000,     // default null = disabled
});
```

- Trigger: every N **persisted** events (counted per event, not per flush).
- Wire format: `IEventStoreSnapshot.SaveSnapshotAsync(id, new ActorSnapshot(version, payload))`;
  `version` equals the number of events the payload covers (`version == event count`).
- Failures never affect a command: a throwing `TakeSnapshot`, a failing store, or
  a throwing `RestoreSnapshot` is reported through `OnSnapshotFailed` /
  a warning log, and recovery falls back to replaying the whole stream.
- `IsReplaying` is `protected`: override `Mutate`-driven read-model publication
  with `if (IsReplaying) return;` to avoid O(n) work per replayed event
  (otherwise a rebuild is O(n²)).
- Schema tag: override `SnapshotSchema` (default `null`) with a version string
  such as `"CounterState/v1"` and **bump it whenever the payload layout or its
  meaning changes**. Changing it invalidates every stored snapshot once — one
  full replay — and normal speed returns after the aggregate flushes another
  `SnapshotEveryNEvents` events. Keep it a type-level constant: a per-instance
  value that differs between the writing and the rebuilding actor silently
  degrades every recovery to a full replay.
- With a non-null tag the framework wraps the payload in an envelope and
  compares the tags on restore; a mismatch (or a payload without an envelope
  while the actor declares a tag) discards the snapshot and replays the whole
  stream. Only `null` opts out — `""` is a real tag. A tag longer than 255 UTF-8
  bytes writes no snapshot at all (reported through `OnSnapshotFailed`).
  Stores must keep treating the payload as **opaque bytes**: never parse it, and never
  assume it equals your `TakeSnapshot()` output.

```
[PAS1][1-byte UTF-8 schema length][UTF-8 schema][your payload]
```

### Event Log Reader (IEventLogReader)

Business code is written against `IActorSystem` and receives actors; no business-facing member
returns a collection of events. `IEventStore` is the **store author's** persistence SPI: persist
the appended events and serve them back, with `LoadAsync` kept as the runtime's fallback read.
Tools and projections read through `IEventLogReader` instead — `GetVersionAsync`, `OpenAsync`,
`PeekFirstAsync` — where `OpenAsync` returns a forward-only cursor:

```csharp
await using var cursor = await reader.OpenAsync(id, fromVersion);  // 1-based, inclusive
ulong end = cursor.End;                    // stream length observed by this open
while (await cursor.MoveNextAsync())
{
    var version = cursor.CurrentVersion;   // strictly ascending
    var @event = cursor.Current;
}
```

- One observation: `End` is the stream length taken at `OpenAsync` and never changes for the
  cursor's lifetime, so the rollback guard and the tail length come from a single open, and the
  cursor never yields more than `End`.
- Capability discovery is one rule — `eventStore is IEventLogReader`. A store that implements the
  reader lets a snapshot-accelerated rebuild read only the tail after the snapshot (a file store
  can classify the head and deserialize only the tail); a store without it keeps working through
  `LoadAsync`, which reads and deserializes the whole stream.
- `InMemoryEventStore` implements `IEventLogReader`; for any other store it is optional and
  purely additive.

### JSONL Event Store (opt-in)

`PicoActor` runs actors; it ships no store. Two packages provide one:
`PicoActor.EventStore.InMemory` (the in-memory default, registered with
`AddPicoActorInMemoryStore()`) and `PicoActor.EventStore.Jsonl` (durable, described here).

`PicoActor.EventStore.Jsonl` keeps one append-only JSONL file per aggregate
(`<root>/<aggregateId>.jsonl`, one JSON object per line) with atomic snapshot sidecars in the
sibling `<root>-snapshots` directory. It implements `IEventStore`, `IEventLogReader`,
`IEventStoreSnapshot`, `IEventStoreEnumerator`, `IArchivedStreamStore` and `ICompactedEventStore`, is AOT-safe (PicoJetson source generation), and
is **single-process**: two store instances over one directory do not share gates, so concurrent
writers fail loudly instead of tearing a stream.

```bash
dotnet add package PicoActor.EventStore.Jsonl
```

```csharp
using PicoActor.EventStore.Jsonl;

// Registration lives on the event BASE, in YOUR assembly: one [PicoDerivedType] per concrete
// event. [PicoSerializable] on the derived type is NOT enough — the generator ignores type
// parameters, so a bare derived type leaves TEventBase without a serializer and the FIRST
// append throws.
[PicoDerivedType(typeof(CounterCreated), "counter-created")]
[PicoDerivedType(typeof(CounterIncremented), "counter-incremented")]
public abstract record CounterEvent : IEvent;

public sealed record CounterCreated(int Initial) : CounterEvent;

public sealed record CounterIncremented(int Delta) : CounterEvent;

var store = new JsonlEventStore<CounterEvent>(
    "/var/lib/myapp/streams",
    new JsonlEventStoreOptions { FlushToDisk = true }
);
var system = new ActorSystem(new ActorSystemOptions { EventStore = store });
```

- **A missed registration is a build finding, not a first-write surprise**: the package embeds the
  `PICOSTORE001` analyzer, which flags a domain event that no `[PicoDerivedType]` lists (a project
  that only uses the in-memory store never pays for it).
- **Torn tail vs corruption.** The unterminated final line — the only shape a process crash leaves
  — is ignored, never counted and never thrown; the next append truncates it. A **terminated** line
  that fails to deserialize is corruption and throws (the final line included), and the store does
  not repair it, because repairing is guessing. That is the documented cost of leaving
  `FlushToDisk` at its default `false`: bytes reach the OS (another reader sees the event
  immediately) but not the platter, so a power loss can leave a terminated garbage line. Set
  `FlushToDisk = true` to fsync every append.
- **Cursor and tail-only rebuild.** `GetVersionAsync`, the cursor's `End` and its byte positioning
  come from one cheap scan (complete, non-blank, terminated lines — no JSON validation, no
  deserializer), so a snapshot-accelerated rebuild opens at `snapshot.Version + 1` and deserializes
  only the tail (`N − v` events). The saving is deserialization and allocation, not disk I/O: the
  head is still read once as bytes. No serializer "skip" probe is needed — a generic stream holds
  only events, so an unreadable line is corruption, not a foreign record.
- `MaxAggregateLocks` (default `1024`) bounds the per-aggregate gate table; an evicted entry costs
  one re-scan on that aggregate's next append, never correctness. `Logger` is independent of the DI
  `ILoggerFactory`: pass the same logger explicitly to see the store's warnings in your log.
- Not in this release: multi-process writers, foreign (non-event) lines, encryption/compression. (Archiving and stream compaction are opt-in capabilities — see «Archived Streams» and «Stream Compaction».)
  Framework events need **no second codec**: bindings route them to serializers generated in the
  store package (see «Framework events (event type bindings)» below).
- **Archiving MOVES a finished stream; WHICH streams to archive is still the application's policy.**
  The framework declares a terminal (`ITerminalEvent` / `EventSourcedActor.IsTerminalEvent` /
  `SagaActor`) and asks it through `IActorSystem.IsTerminalEvent<T>(lastEvent)` (static marker or
  conditional override; no rebuilt actor, no stream I/O). A store may declare the optional
  `IArchivedStreamStore` capability, and `IActorSystem.TryArchiveAsync<T>` is the framework gate:
  only a terminal stream can be moved to the cold root, `LoadAsync` keeps its "absent" answer for
  an archived stream, `AppendAsync` is refused and `GetAsync` never resurrects; restore brings
  events, version and snapshot back. Retention, deletion and compaction are still out of scope
  (see «Archived Streams (IArchivedStreamStore)» below).

- **Stream compaction is opt-in (`ICompactedEventStore`).** `JsonlEventStore` also implements the
  optional compaction capability: a snapshot-covered prefix is cut into immutable
  `<root>-segments/<actorId>/seg-00000001.jsonl` segments listed by the atomic JSON
  `<root>-segments/<actorId>/manifest.json`, while the hot stream gets the header
  `#!PASTREAM/1 base=<n> kind=<kind>` and keeps ABSOLUTE versions above the base. Segments are never
  rewritten; retention (`TryDeleteSegmentAsync`) deletes only the oldest whole segment. Releases before
  2026.19.0 cannot read a compacted stream (loud failure). See «Stream Compaction» below.
#### Stream naming (`FileNameFormat`)

`JsonlEventStoreOptions.FileNameFormat` picks how a stream **file is named**; the line format is
identical in both modes, so only the names differ and an existing directory stays readable.

| Value | Stream file | What it buys |
|---|---|---|
| `IdOnly` (default) | `<id:D>.jsonl` | the historical layout, reproduced byte for byte — no migration, no change for an existing directory |
| `TypePrefix` | `<type>-<id:D>.jsonl` | the type rides in the name, so `ListAggregateIdsAsync` resolves the ids from file names alone: **zero file opens** per enumeration |

`{type}` is `events[0].GetType().Name` — the concrete type of the stream's **first persisted event**
(a generic type keeps its backtick arity) — and it is **fixed when the stream is created**: a later
batch whose first event is of another type still appends to the name the stream was born with.

- **Migrating to `TypePrefix`.** PicoAgent already names its streams `{type}-{id}.jsonl`, so pointing
  this store at such a directory with `FileNameFormat = TypePrefix` needs **no rename at all** — the
  directory is readable as it stands, and snapshots carry over unchanged too (they are keyed by
  aggregate id, `<id:D>.snap`, never by the stream's name). The reverse is not offered: a prefix is
  part of the name, so an `IdOnly` store cannot derive it and would need every file renamed.
- **A mixed directory is diagnosed, never merged.** Entries valid only under the *other* layout are
  counted (`ForeignFormatFiles`, by NAME and monotonic: it gates the `IdOnly` duplicate guard) and
  reported as **one** Warning per scan (detection is symmetric: `<id>.jsonl` under `TypePrefix` and
  `<type>-<id>.jsonl` under `IdOnly` both count as "other format"). The whole-directory diagnosis
  counts **histories**, not names: a directory with **zero** configured-format histories and **some
  non-empty** other-format ones throws `InvalidOperationException` naming both counts, both formats
  and the ways out — from enumeration, construction and the lazy pass alike — instead of reporting an
  empty system, while a directory of zero-length leftovers (a failed append leaves one) is an *empty*
  store and stays silent. A stream of *another event type* is not a mixture: that is the normal case,
  and it costs no counter and no log line. An append for an id that already holds a non-empty stream
  in the other layout — or two different prefixes — is refused before a byte is written.
- **Cost.** `TypePrefix` pays one filename pass at construction (to learn the id → type map), one per
  resolved miss, and one `stat` per append for the duplicate guard. `IdOnly` pays **nothing** at
  construction and nothing for an append to a stream it already has; its single directory pass runs
  lazily at the first observation of a stream it does not have, and never again. An empty batch writes
  nothing and creates nothing in either mode, but it resolves its path exactly like a writing append
  and still validates `expectedVersion`.
- **The miss cache serves READS only.** A `TypePrefix` miss is remembered — a bounded set of 4,096 ids,
  emptied rather than grown past it — and shared single-flight, so a burst of **concurrent probes of ONE
  absent id** shares a single pass, and **repeats of that id** are free; a **different** absent id pays
  a pass of its own. An **append never trusts that memory**: resolving "no stream" there would fork a
  second name beside a stream an external writer created after the map was built, so an append re-scans
  on a miss and, on success, drops only **its own** entry — never wholesale, and without taking the scan
  gate. The price is stated: a *read* may answer "empty" for a stream that appeared beside it until the
  next pass — and a host that never passes again sees the stale answer until a **new instance** re-reads
  the directory. `NegativeCacheInvalidations` counts the entries an append actually falsified
  (identically `0` under `IdOnly`, which never remembers a miss).
- **A stale map is corrected by the next SCAN.** A rival prefix that arrives after the map was built is
  not found by a read (a map hit costs no pass), and *not* by an append either: the store adds no
  directory pass to the append path to close that window, because it would give back exactly what the
  map buys on the one path that pays per append. The next classification pass — an enumeration, or the
  miss of an unknown id — records the conflict, and from then on every append for that id is refused
  and names both files.
- **A broken root or an occupied name is named, not absorbed.** A root that exists as a **file** raises
  `IOException` (nothing can be enumerated, opened or created there); a stream NAME occupied by a
  **directory** raises `InvalidOperationException` naming the obstacle — on the read path and the
  append path alike, in both formats — instead of "empty aggregate" or a bare sharing violation. A
  failed lazy pass (misconfiguration, unreadable root, root that is a file) is **latched**: the same
  exception is raised by every later observation and the directory is never re-scanned, so the only
  recovery is a new store instance once the directory is fixed.

#### Framework events (event type bindings)

`SagaCompleted`/`SagaFailed` are `sealed`, derive from `IEvent` and not from your `TEventBase`, so a
saga stream holds a type your serializer never met. `JsonlEventStoreOptions.EventTypeBindings` routes
framework events into the same store — the framework pre-registers `SagaCompleted → PicoActorSagaCompleted`
and `SagaFailed → PicoActorSagaFailed` (`TryAdd`, so your own `Add<T>(tag)` wins; `FrameworkDefaultCount`
is how many defaults were actually applied, `0…2`, and `RegisteredCount` is the total).

- **`Add<T>(tag)` routes only; it generates nothing.** The tag is the line's `$type` and what the read side
  sniffs (first member, case-insensitive, unconditional fallback to `TEventBase`), so the type still needs
  a generated serializer. `[GenerateSerializer(typeof(T))]` on a **positional record** does not work
  (PicoSerDe's attribute pipeline cannot see a primary constructor: `CS7036`/`CS8852`); the working form is
  a **closed call site** — the literal calls in `FrameworkEventSerializers.Generate()`. A bound type with
  no generation point is refused at the **first append** (`InvalidOperationException`, with the remedy).
- **Mixed batches are one write:** `TEventBase` and bound events share a batch — one buffer, one write,
  one flush.
- **Naming.** The two framework tags are the tags production corpora already carry, and permanent wire
  format (no alias). A stream is named by its first event's CLR short name as usual; under `TypePrefix`,
  a name outside every registered *type* prefix (`unknown-<id>.jsonl`, a host's own categorisation) is
  reachable **by id**, invisible to type enumeration, never counted `ForeignFormatFiles` and never
  triggers the whole-directory throw. A prefix contains no `-`; equal short names share one prefix.
- **`SagaCompleted.Result` is `object?` — and it is persisted.** The generated writer dispatches on the
  **runtime** type, so what a durable store keeps is what the value was: `null` becomes
  `{"Result":null}` and reads back `null`; a `string` or a `bool` round-trips as itself; an **integer
  reads back as `long`** (write `7`, read back `7L` — one JSON number type, 64-bit, so every integer
  kind meets there, and that widening is the documented behaviour, not a bug). A runtime type the
  any-value chain has **no JSON form for** — a plain `new object()`, say — is refused **before a byte
  is written**: the terminal batch throws `FormatException` ("has no JSON form in the any-value chain;
  write it with a concrete member type or a custom converter") and leaves no file, no version behind.
  `MarkComplete(result)` with a `null`, `string`, `bool` or integer result therefore persists and
  replays; for anything richer, put the structure in a business event of your own base and keep
  `Result` to those forms.
- **Registration rules.** Bindings live on the options instance — `options.EventTypeBindings.Add<T>(tag)`
  before the store is constructed: the constructor **freezes and copies** the table, so a later `Add`
  throws instead of being silently ignored. One type has exactly one tag and one tag names exactly one
  type (the same pair again is a no-op **before the freeze**; a tag is non-blank and carries no quote,
  backslash or control character). A base that already covers the framework events (`IEvent`
  itself) is refused at construction — they would be both ordinary and bound events — and so is a bound
  type assignable to `TEventBase`. `with` copies the **reference**: a clone and its original share one
  table, frozen state included, so a clone's `Add` throws and names the *other* store — build
  `new JsonlEventStoreOptions()` for an independent table.
- **A binding's tag must differ from every `[PicoDerivedType]` discriminator on `TEventBase`.** One tag
  has one owner, and the read path asks the **bindings** first: a collision would read the base's own lines
  as the bound type, losing that event type and its members. The constructor therefore **refuses** it with
  an `InvalidOperationException` naming the tag, before anything is frozen — no silent substitution is
  possible. (The one residual hole: a derived event whose reader *recognises* the tag and then throws — its
  own validation, not a missing registration — which the construction-time probe cannot distinguish from an
  unknown tag.)

### Idle Passivation (opt-in)

Actors stay in memory until stopped. For workloads with many long-lived
aggregates, an idle budget reclaims the materialized state of actors that can be
rebuilt:

```csharp
var system = new ActorSystem(new ActorSystemOptions
{
    EventStore = store,
    IdleTimeout = TimeSpan.FromMinutes(5),        // default null = disabled
    IdleSweepInterval = TimeSpan.FromSeconds(30), // default: half the budget, min 1s
});
```

- Candidates are **only rebuildable event-sourced actors**: an
  `EventSourcedActor` whose concrete type was registered **with a rebuild
  factory**. Non-ES actors are never touched (their state cannot be rebuilt).
- A candidate must be initialized, not processing a command, have an empty
  mailbox, and be idle for the whole budget. The stop travels through the
  mailbox as a framework sentinel, so it lands on a message boundary; the stop
  request is ownership-checked, so a stale request cannot remove a newer
  instance of the same id.
- `SagaActor` is exempt (`CanBePassivated => false`): waiting for an external
  reply looks idle, and reclaiming it would drop that reply.
- Reactivation is explicit: `GetAsync<T>(id)` replays the stream (or restores
  the snapshot and replays the tail). Until then `Send`/`AskAsync` behave
  exactly like any unregistered id (`KeyNotFoundException`) — `AskAsync` has no
  type parameter, so it cannot choose a rebuild factory.
- Observability: `SweepIdleActorsAsync()`, `PassivatedCount`, `ReactivatedCount`,
  and a per-rebuild log line with the replayed event count.

### Terminal Events (EventSourcedActor)

`SagaActor`'s terminal state comes from framework events; an ordinary
`EventSourcedActor` can declare its own: implement `ITerminalEvent` on the
event type that ends the stream, or override `IsTerminalEvent(IEvent)` for a
conditional rule (e.g. only a *final* outcome ends the session). Declaring
nothing leaves the actor exactly as it was.

```csharp
public sealed record ChatTurnEnded(string Reason) : IEvent, ITerminalEvent;

// or, conditional:
protected override bool IsTerminalEvent(IEvent e) => e is SessionOutcome o && o.IsFinal;
```

Once the terminal event is applied (live or on replay):

- **the terminal event is the LAST event of its stream** — `RaiseEvent` after it
  (even in the same batch) throws; commands arriving afterwards are refused
  (`AskAsync` faults `InvalidOperationException("Actor {id} already terminated.")`,
  a `Send` is dropped);
- the actor **auto-stops** and leaves the registry;
- **`GetAsync` never resurrects it** — a rebuild of a terminal stream answers
  `null` (the last event decides, even when a snapshot restored past it);
- a terminal flush writes no snapshot;
- the instance's `IsTerminal` is true (restored by replay — the stream is the fact).

Because the last event decides, a sweep can read "last event is terminal" as
"this stream is terminal" — no per-kind table, no index: enumerate ids
(`IEventStoreEnumerator`) + read the last event (`IEventLogTailReader.ReadTailAsync(id, 1)`).

To judge that last event, ask the framework's predicate — the same rule the
rebuild uses, needing neither a materialized actor nor stream I/O:

```csharp
var tail = await tailReader.ReadTailAsync(streamId, 1);
var terminal = system.IsTerminalEvent<SessionActor>(tail!.Events[^1]);
// or: system.IsTerminalEvent(typeof(SessionActor), lastEvent)
```

It covers both the static marker (`ITerminalEvent`) and an actor's conditional
override. The actor type must be registered with a rebuild factory (the same one
`GetAsync` uses); the predicate it asks is pure, so the answer is identical live
and on replay.

### Archived Streams (IArchivedStreamStore)

A store **may** declare the optional archive capability — discovered like every other optional
port (`store is IArchivedStreamStore`); `IEventStore` itself is unchanged and
`InMemoryEventStore` does not declare it. Archiving moves a finished stream (and its snapshot
sidecar) to a cold root; it is not retention or deletion — compaction is the separate `ICompactedEventStore` capability.

```csharp
// the framework gate: only a TERMINAL stream may be archived
var outcome = await system.TryArchiveAsync<SessionActor>(id);
// ArchiveOutcome: Archived | AlreadyArchived | NotFound | NotTerminal
// or: system.TryArchiveAsync(typeof(SessionActor), id)

await archivedStore.IsArchivedAsync(id);      // true when in the cold root
await archivedStore.TryRestoreAsync(id);      // cold -> hot, false if absent
await archivedStore.ListArchivedAsync();      // all archived ids
await archivedStore.ListArchivedAsync(nameof(SessionStarted)); // filter by first-event type
```

- **Only terminal streams move.** `IActorSystem.TryArchiveAsync<T>` reads the last event
  (`IEventLogTailReader`) and asks `IsTerminalEvent` (the same rule the rebuild uses: static
  `ITerminalEvent` or conditional override) — a non-terminal stream answers `NotTerminal` and
  stays hot. A store without the capability or the tail reader throws `InvalidOperationException`.
- **The `IEventStore` contract does not change.** An archived stream has no hot file, so
  `LoadAsync` answers empty — ask `IsArchivedAsync` first to tell "archived" from "absent".
  `AppendAsync` on an archived stream throws `InvalidOperationException` until restored.
- **`GetAsync` never resurrects an archived stream** — it answers `null`, the same refusal an
  already-terminal stream gets.
- **Restore is lossless:** `TryRestoreAsync` moves events, version and the snapshot back to the
  hot root. Hot and cold halves for one id are never merged: both archive and restore refuse with
  `InvalidOperationException` and move neither.
- **The JSONL store's default cold root is `<root>-archive`** (snapshots in
  `<root>-archive-snapshots`; override with `JsonlEventStoreOptions.ArchiveRoot`). That is the
  layout PicoAgent's sidecar already uses (`data/event-store-archive`), so an existing cold root
  is taken over in place: no file is rewritten, the stream name (and `FileNameFormat` layout) is
  kept, and restore moves it back the same way.


### Stream Compaction (ICompactedEventStore)

A store **may** declare the optional compaction capability — discovered like every other optional
port (`store is ICompactedEventStore`); `IEventStore` and `IActorSystem` are unchanged and
`InMemoryEventStore` does not declare it. A store that declares it must also implement
`IEventStoreSnapshot`: a durable snapshot at `atVersion` is the precondition for a cut, and the
snapshot is never rewritten or deleted by one. Compaction is a **mechanism only**: when to cut,
which streams may be compacted (typically index-style streams with no downstream projection
consumers) and the retention policy are the application's policy.

```csharp
var store = new JsonlEventStore<CounterEvent>(root);   // implements ICompactedEventStore + IEventStoreSnapshot
if (store is ICompactedEventStore compacted)
{
    var snapshot = await store.LoadSnapshotAsync(id);   // the version to cut AT
    if (snapshot is not null)
    {
        var outcome = await compacted.TryCompactAsync(id, snapshot.Version);
        // CompactOutcome: Compacted | AlreadyCompacted | NotFound | NoSnapshot |
        //                 SnapshotMismatch | VersionOutOfRange
    }

    var slice = await compacted.LoadSliceAsync(id);          // (BaseVersion, hot events, EndVersion)
    var full = await compacted.LoadFullHistoryAsync(id);     // versions 1..End across segments + hot slice
    var segments = await compacted.ListSegmentsAsync(id);    // retained StreamSegment list
    var archived = await compacted.ReadSegmentAsync(id, 1);  // one immutable segment's events
    await compacted.TryDeleteSegmentAsync(id, 1);            // retention: oldest segment only
}
```

| member | what |
|---|---|
| `GetBaseVersionAsync(id)` | the hot stream's `BaseVersion` (0 = never compacted / legacy / absent) |
| `LoadSliceAsync(id)` | one consistent `(BaseVersion, EndVersion, Events)` of the hot slice |
| `LoadFullHistoryAsync(id)` | escape door: versions 1..End merged from retained segments + hot slice; a retention gap throws `InvalidOperationException` |
| `TryCompactAsync(id, atVersion)` | cut `(BaseVersion, atVersion]` into a new immutable segment and advance the base |
| `ListSegmentsAsync(id)` / `ReadSegmentAsync(id, ordinal)` | retained `StreamSegment` list / one segment's verified events |
| `TryDeleteSegmentAsync(id, ordinal)` | retention: delete ONE whole segment, oldest only |

- **Absolute versions + BaseVersion.** After a cut the hot stream holds versions `BaseVersion+1..End`.
  `GetVersionAsync`, `IEventCursor.End`/`CurrentVersion`, `EventLogTail.End`/`EventLogRange.End` and
  `AppendAsync` speak ABSOLUTE versions. `LoadAsync`, `IEventLogReader`, `IEventLogTailReader` and the
  offset reader serve the HOT SLICE ONLY: a `fromVersion` at/below the base skips the archived prefix,
  and a tail/range inside the archive answers empty (never an error). Cross-segment reads go through
  `LoadFullHistoryAsync` or `ReadSegmentAsync`.
- **Segments are immutable and contiguous.** One cut = one segment covering `(FromVersion, ToVersion]`
  (exclusive lower, inclusive upper); consecutive retained segments satisfy
  `S[n].ToVersion == S[n+1].FromVersion`, and a segment holds exactly `ToVersion - FromVersion` events
  as raw hot-stream bytes (never re-encoded). Retention deletes only the OLDEST whole segment; the
  manifest is updated atomically BEFORE the file is removed.
- **Crash-safe order.** snapshot durable → segment temp+fsync+rename → manifest temp+fsync+rename →
  hot-stream temp+fsync+rename. A crash leaves either an invisible orphan segment (adopted by the next
  same-version cut when its header matches) or a manifest leading the hot header (reads still trust
  the header; the next cut self-heals the hot rewrite). Nothing is lost or renumbered.
- **Snapshot is part of the truth; the escape door is never silent.** The snapshot stays loadable and
  a cut never touches it. A missing, rejected or older-than-base snapshot falls back to
  `LoadFullHistoryAsync` (retained segments + hot slice); if retention deleted the prefix needed to
  reach version 1, `GetAsync` throws `InvalidOperationException` — never null and never a partial
  state. Keep a snapshot that covers any prefix you delete from the oldest segments.
- **JSONL layout and compatibility.** `JsonlEventStore` implements `ICompactedEventStore`; its segment
  root defaults to `<root>-segments` (override with `JsonlEventStoreOptions.SegmentRoot`; never inside
  `ArchiveRoot`), holding `<actorId>/manifest.json` and `<actorId>/seg-00000001.jsonl`. The first cut
  adds the header line `#!PASTREAM/1 base=<n> kind=<kind>` at the top of the hot stream, written
  atomically with the truncation, so old streams stay byte-identical with base 0. **Releases before
  2026.19.0 cannot read a compacted stream** (loud failure); upgrade before compacting, or downgrade
  only after restoring an uncompacted copy. Archiving a compacted stream moves only the hot stream and
  its snapshot; the segment directory stays in place.
### SagaActor (Finite-Life Coordinator)

`SagaActor extends EventSourcedActor` — for cross-aggregate operations with a
finite lifecycle. Unlike a regular EventSourcedActor whose mailbox runs
forever, a SagaActor **auto-stops** after the framework persists its terminal
event.

Terminal state is **framework-generated**: `MarkComplete(result)` appends a
`SagaCompleted(result)` event to the same batch as your business events
(atomic append — completion and persistence cannot diverge); an uncaught
business exception appends `SagaFailed(reason)` (`"ExceptionType: message"`,
truncated to 512 chars) and propagates `SagaExecutionException(Id, Reason)` to
the caller. Subclasses never raise or handle these events — `Mutate` only sees
business events.

```csharp
public sealed class OrderSaga : SagaActor
{
    private int _step;
    private Guid _orderId;

    public OrderSaga() { }  // Parameterless — commands via mailbox

    protected override async ValueTask<object?> OnMessageAsync(ICommand command)
    {
        if (command is PlaceOrder cmd)
        {
            var orderId = cmd.OrderId;   // local — state changes only via Mutate
            if (_step < 1) RaiseEvent(new OrderPlaced(orderId));
            if (_step < 2) RaiseEvent(new PaymentReserved(orderId));
            MarkComplete(orderId);  // framework appends SagaCompleted(orderId) atomically
            return orderId;
        }
        return null;
    }

    protected override void Mutate(IEvent @event)
    {
        switch (@event)
        {
            case OrderPlaced e: _step = 1; _orderId = e.OrderId; break;
            case PaymentReserved: _step = 2; break;
            // SagaCompleted/SagaFailed are filtered by the framework — never here
        }
    }

    protected override async ValueTask ResumeAsync()
    {
        // Re-evaluate after crash recovery. Idempotent — _step guards skip
        // completed steps; may AskAsync external aggregates or no-op to wait.
        await OnMessageAsync(new PlaceOrder(_orderId));
    }
}
```

**Lifecycle:**

```
CreateAsync(cmd) → mailbox processes cmd → MarkComplete(result)
→ framework appends SagaCompleted(result) in the same flush batch (atomic)
→ ProcessAsync returns → auto-stop (fire-and-forget) → removed from registry
```

Business failure: `OnMessageAsync`/`ResumeAsync` throws → framework discards
uncommitted business events, appends `SagaFailed(reason)`, auto-stops, and
faults the Ask caller with `SagaExecutionException(Id, Reason)`. Infrastructure
failures (store down) are **not** terminal — events roll back and the saga
stays Running.
If persisting `SagaFailed` itself fails (store still down), no terminal state is produced and the **original** exception propagates to the caller.

**Crash recovery:** `GetAsync` replays events → the framework restores
`Completed`/`Failed` from `SagaCompleted`/`SagaFailed` (terminal sagas stay
dead — `GetAsync` returns null). Sagas without a terminal event get
`ResumeAsync()` called, and if that reaches the terminal state the framework
persists `SagaCompleted` in the same flush. Recovery is explicit pull, not
background magic.

**Explicit batch recovery:**

```csharp
var results = await system.ResumeInterruptedSagasAsync<OrderSaga>(
    nameof(OrderPlaced));

foreach (var r in results)   // SagaResumeResult(Id, Status, Reason?)
{
    // SagaResumeStatus.Completed | Failed (Reason) | Running
}
```

`ResumeInterruptedSagasAsync<TSaga>(firstEventType, match?)` enumerates sagas
by first-event type name, single-flights each through `GetAsync`, and returns
the post-resume classification: `Completed` / `Failed` (with the framework
recovered reason) / `Running` (still waiting for external input). Already
terminal sagas are never resurrected; already-live sagas are classified
in-place. Idempotent and safe to retry (single-flight per id); a store failure
fails fast so the caller can retry the whole batch.

**Process manager pattern:** the same base class covers process managers —
external events are translated to commands by an application-level event
handler (e.g. a PicoMediator subscriber), which then sends them to the saga's
mailbox. Events never go directly into actors; the saga only sees commands.

**Convenience API:**

```csharp
var execution = await system.ExecuteSaga<OrderSaga, Guid>(new PlaceOrder(orderId));
// SagaExecution<Guid>(Id, Result) — saga auto-stops, no StopAsync needed
```

`ExecuteSaga<TSaga, TResult>(command)` does `CreateAsync` + `AskAsync` in one
call. Returns `SagaExecution<TResult>(Id, Result)`; on business failure it
throws `SagaExecutionException(SagaId, Reason)` so the caller always gets the
saga id.

### Persist-then-Mutate Pipeline

```
OnMessageAsync → RaiseEvent (record only, no state change)
              → AppendAsync (persist to IEventStore)
              → Mutate (apply events to in-memory state)
              → Reply to caller (only after success)
```

If `AppendAsync` fails, uncommitted events are discarded and `Version`
is rolled back. The actor is **not poisoned** — the next message
processes cleanly.
`Mutate` must be a pure function that never throws; if it does, the batch is already durable and the actor is **stopped** (removed from the registry) instead of continuing with untrusted state.

### Messaging: Ask vs Send

| Pattern | Method | Semantics |
|---------|--------|-----------|
| Request-Reply | `AskAsync<TResult>(id, command)` | Returns result after message processing |
| Fire-and-Forget | `Send(id, command)` | No reply; failures routed to UnhandledErrorHandler (stderr without a logger); throws for unknown actors / closed mailbox (stop race) |

### OutputChannel

Actors broadcast `ActorOutputEvent` messages to external subscribers:

```csharp
counter.OutputWriter = channel.Writer;
// Inside OnMessageAsync:
WriteOutput("Incremented", data: "Delta=5");
```

### Spawn

Actors create child actors via `System` reference:

```csharp
protected override async ValueTask<object?> OnMessageAsync(ICommand command)
{
    if (command is SpawnChild s)
    {
        var child = await System!.CreateAsync<Worker>(s.Cmd);
        return child.Id;
    }
    return default;
}
```

---

## Module Integration

### PicoDI

```csharp
var container = new SvcContainer();
container.AddPicoActor();               // Registers IActorSystem — no store
container.AddPicoActorInMemoryStore();  // PicoActor.EventStore.InMemory: the in-memory default

// Custom event store
var store = new InMemoryEventStore();
container.AddPicoActor(store);

// From PicoCfg
var cfg = CfgBind.Bind<ActorConfig>(configuration, "Actor");
container.AddPicoActor(cfg);
```

`IActorSystem` is a **Singleton**. If `ILoggerFactory` is registered,
a logger is automatically injected.

`AddPicoActor()` no longer registers a store, and it does not fail at registration time: the
**resolve** of `IActorSystem` throws `InvalidOperationException` naming
`AddPicoActorInMemoryStore()` (so registration order stays free, and an explicit
`AddPicoActor(store)` still wins).

### Custom IEventStore

```csharp
public sealed class PostgresEventStore : IEventStore
{
    public ValueTask<ulong> AppendAsync(Guid actorId, ulong expectedVersion,
        IReadOnlyList<IEvent> events) { /* INSERT with concurrency check */ }

    public ValueTask<IReadOnlyList<IEvent>> LoadAsync(Guid actorId)
    { /* SELECT ordered by version */ }

    public ValueTask<IEvent?> PeekFirstAsync(Guid actorId)
    { /* SELECT first event (recovery enumeration) */ }
}
```

### Event Outflow (PicoMediator)

`IEvent : INotification` — domain events are first-class PicoMediator
notifications. After persist+mutate, the framework publishes them as context
envelopes through the `IDomainEventPublisher` hook; replay (recovery) never
republishes.

**Message taxonomy (from PicoMediator):** every message derives from `IMessage`. `ICommand` is an
intent and may answer; `INotification` is a broadcast that is not promised to be a fact; `IEvent`
is a notification that **is** a fact, and is therefore the only type `IEventStore` accepts. The
transport envelope (`DomainEventEnvelope`) is deliberately an `INotification` and never an `IEvent`
— it is broadcastable, never appendable. Decide in that order: answers something → `ICommand`;
a fact you may store or replay → `IEvent`; otherwise broadcast → `INotification`.

`MediatorDomainEventPublisher` is the out-of-the-box adapter: it wraps each
event in a `DomainEventEnvelope(actorId, version, event)` and publishes it via
`Publish<DomainEventEnvelope>` (compile-time generic, AOT-safe) with per-event
isolation — one failing subscriber never blocks later events.

### Subscribing to Domain Events (declare-and-subscribe)

Event handlers are plain classes implementing `IDomainEventSubscriber<TEvent>`
— PicoActor.Gen (embedded in PicoActor.Abs) scans and auto-registers them;
no manual wiring. The handler receives a typed envelope carrying the source
aggregate context (`ActorId`, `Version`) plus a narrow `ICommandSender` port:

Handlers may be declared as classes or records. An implementation with no accessible (public or internal) instance constructor fails the build with **PICA001** instead of emitting broken registration code.

```csharp
public sealed class OrderPaidHandler : IDomainEventSubscriber<OrderPaid>
{
    public ValueTask Handle(DomainEventEnvelope<OrderPaid> envelope, ICommandSender sender, CancellationToken ct)
    {
        sender.Send(envelope.Event.OrderId, new ShipOrder(envelope.Event.OrderId));
        return default;
    }
}
```

// Wiring: AddPicoMediator registers IMediator; AddPicoActor() auto-detects it in the
// ActorSystem factory and wires event outflow (lazy — Scoped-compatible).
var container = new SvcContainer();
container.AddPicoMediator();  // declare-and-subscribe: auto-registers subscribers
container.AddPicoActor();     // auto-wires MediatorDomainEventPublisher
container.Build();
await using var scope = container.CreateScope();
var system = (IActorSystem)scope.GetService(typeof(IActorSystem));

// Explicit wiring for custom publishers: AddPicoActor(IPublisher)
// (the publisher instance must be available before Build()).
```

> **Local development (ProjectReference):** analyzers do not flow through
> `ProjectReference` chains — project consumers must add a direct reference to
> `PicoActor.Gen` (`<ProjectReference Include="..\src\PicoActor.Gen\PicoActor.Gen.csproj"
> OutputItemType="Analyzer" />`, mirroring `tests/PicoActor.Tests`). NuGet
> consumers get the generator automatically via `PicoActor.Abs`'s
> `buildTransitive` props — no extra reference needed.

Events flow out as envelopes through PicoMediator after persist+mutate; replay
never publishes. Handler failures never affect the actor (per-event isolation).
Translation loops (event → command → event) are intended; keep handlers
idempotent and bounded.

> **Hand-wiring a subscriber bridge means calling the package's entry point.** The envelope
> bridge that narrows `DomainEventEnvelope` to `IDomainEventSubscriber<TEvent>` is **internal**
> to `PicoActor.Abs` — it is deliberately not part of the public surface, because one generic
> implementation serves every event type. Code that registers the subscribers itself instead of
> relying on the generated registrations must therefore call
> `EnvelopeSubscriberBridges.RegisterSubscriberBridge<TEvent>(container)`, not
> `new EnvelopeSubscriberBridge<TEvent>(...)` (which does not compile outside the package).
> **Generated code does not call this.** It registers one transport dispatcher per assembly
> (`EnvelopeDispatcher_<asm>`), which switches on the event type and calls
> `EnvelopeSubscriberBridges.Deliver`. `RegisterSubscriberBridge<TEvent>` is the manual path: it
> gives you one bridge per **distinct event type** (not per handler — a type with five handlers
> still gets one bridge) and is public only so that a hand-written registration has a supported
> way in.

> **Generates only what the assembly uses.** An assembly with no
> `IDomainEventSubscriber<T>` implementation gets **no generated file at all** — not an empty
> configurator. The capability set here is one item (domain-event subscription) and both halves of
> it — the per-handler `Reg<T>` line and the dispatch `switch` arm — are emitted together or not at
> all, because neither works alone: a handler with no `Reg<T>` is invisible to `TryGetServices`, and
> a `Reg<T>` with no arm is never reached. There is no attribute-based capability selector for the
> same reason (it would have one subclass). `PicoActor.EventStore.Gen` is the other half of the
> rule: it emits no code (pure analyzer) and ships inside `PicoActor.EventStore.Jsonl`, so a project
> that does not reference the JSONL store never loads it.

> **Breaking change:** direct `ISubscriber<TEvent>` (PicoMediator)
> subscribers no longer receive PicoActor domain events. Migrate to
> `IDomainEventSubscriber<TEvent>`; the envelope's `ActorId`/`Version` replace
> any manually embedded aggregate id. Custom publishers
> (`AddPicoActor(IPublisher)`) now receive `DomainEventEnvelope` instances
> instead of raw events — adapt `Publish<TEvent>` implementations accordingly
> (only the observed payload shape changed; the actor pipeline is unaffected).
> `IEventStoreEnumerator.ListAggregateIds(string)` became
> `ListAggregateIdsAsync(string)` (async) — custom enumerators must update the
> signature.

Notes:
- **Event → command translation is the subscriber's (business-layer) job** —
  PicoActor only publishes; commands enter actors exclusively via the mailbox.
- Publish runs **after persist+mutate** — a failed publish never corrupts
  actor state; events are already durable.
- Recovery is silent: replay never republishes events.
- Framework events (`SagaCompleted`/`SagaFailed`) are typed-subscribable
  like any other event (Abs targets net11.0).
- **Auto-wiring is safe from any resolving scope**: since PicoDI 2026.8.1 (E1)
  singleton factories run against the container-internal root scope, the
  auto-wired IMediator lives until container disposal.
- **Never `AskAsync` the publishing aggregate from its own publish path** — the
  source mailbox is busy flushing the event, so the request would self-deadlock.
  Query read-side projections (separate actors) instead; `Send` to the source
  aggregate is safe (fire-and-forget).
- `Register<T>` must be called once per actor type: a duplicate registration
  now throws instead of silently replacing the first factory.
- `Register<T>` rejects types the runtime cannot serve: a non-`Actor` implementation, or an `IEventSourcedActor` that does not derive from `EventSourcedActor` (persistence is wired for the concrete bases only).
- `StopAsync`/`RequestStop` remove the actor from the registry first, then drain
  the messages already buffered in its mailbox (graceful stop); messages sent
  after the stop fail with `KeyNotFoundException` (or `InvalidOperationException` when the mailbox was already closed — the stop-race window).

---

## Design Philosophy (克制 / 专注 / 优雅 / 高效)

| Principle | In Practice |
|-----------|------------|
| **克制 (Restraint)** | No distributed consensus, no supervision trees — just actors and events. |
| **专注 (Focus)** | Single-threaded per-actor. One message at a time. |
| **优雅 (Elegance)** | Persist-then-Mutate: state changes only after persistence. Rollback is automatic. |
| **高效 (Efficiency)** | AOT-compatible, zero reflection, `net11.0` abstractions. |

---

## Use Cases

- **Agentic AI systems** — each AI agent is an actor with conversation state
- **Workflow orchestration** — SagaActor coordinates cross-aggregate operations with framework terminal events, auto-stop, and explicit batch recovery
- **Game server state** — event-sourced actors for player/game state
- **IoT device state** — in-memory actors with periodic snapshotting

---

## Packages

| Package | Target | Description |
|---------|--------|-------------|
| [PicoActor.Abs](https://www.nuget.org/packages/PicoActor.Abs) | `net11.0` | Core abstractions: `IActor`, `IActorSystem`, `ICommand`, `IEvent`, `IEventStore`, `Actor`, `EventSourcedActor`, `SagaActor` — plus subscription types (`IDomainEventSubscriber<TEvent>`, `DomainEventEnvelope`, `ICommandSender`) and the embedded `PicoActor.Gen` analyzer (declare-and-subscribe) |
| [PicoActor](https://www.nuget.org/packages/PicoActor) | `net11.0` | Runtime: `ActorSystem`, `MediatorDomainEventPublisher` (envelope event outflow), PicoDI integration (`AddPicoActor` auto-wires IMediator + ICommandSender) |
| [PicoActor.EventStore.InMemory](https://www.nuget.org/packages/PicoActor.EventStore.InMemory) | `net11.0` | The in-memory store (`InMemoryEventStore`, moved out of `PicoActor` in v2026.9) + `AddPicoActorInMemoryStore()` |
| [PicoActor.EventStore.Jsonl](https://www.nuget.org/packages/PicoActor.EventStore.Jsonl) | `net11.0` | Durable JSONL event store: append-only, optimistic concurrency, tail-only rebuild via `IEventLogReader`, atomic snapshot sidecars, AOT-safe (PicoJetson) — plus the embedded `PICOSTORE001` registration analyzer |

**Required packages by feature** (verified against the package nuspec):

| Need | Packages to add |
|------|-----------------|
| Actors + event sourcing, in-memory | `PicoActor` (`PicoActor.Abs`, `PicoDI.Abs`, `PicoLog.Abs`, `PicoMediator.Abs`, `PicoMediator` come with it) + `PicoActor.EventStore.InMemory` (with PicoDI: `AddPicoActorInMemoryStore()`) |
| Durable event streams | + `PicoActor.EventStore.Jsonl` (`PicoJetson` comes with it) |
| Declaring `IDomainEventSubscriber<TEvent>` handlers | nothing extra — `PicoMediator` is a dependency of `PicoActor` (the generated configurator registers itself with `MediatorAutoSubscriptionRegistry` from a `[ModuleInitializer]`, and registers each handler with `Reg<T>`) |
| PicoDI wiring / event outflow (`SvcContainer`, `AddPicoMediator`) | + `PicoDI`, `PicoMediator.DI` |

**Target framework floor: `net11.0`, and it is enforced by the dependencies, not by us.** `PicoMediator.Abs`,
`PicoDI` and `PicoLog.Abs` ship `net11.0` only from **`2026.11.3`**, and `PicoJetson` from **`2026.18.0`**. A
project still targeting `net10.0` fails `restore` with **`NU1202`** — the packages have no asset for it, so this
is not something a `<NoWarn>` can paper over.

**If you see `CS0436` naming `EventDispatcher_*`:** that is `PicoMediator.Gen` emitting one dispatcher per
assembly; a library that declares `InternalsVisibleTo` on its test project and shares an event type between them
gets a name collision. It is fixed in **`PicoMediator 2026.11.5`** (the type name now carries the assembly
suffix), so upgrade and then **delete the suppression** — a `NoWarn` kept past the fix hides the signal that the
generator is behind. Judge ownership by the **type-name prefix** in the warning, not by the warning code: only
`EventDispatcher_*` belongs to that generator.

---

## Comparison

| Feature | PicoActor | Akka.NET | Proto.Actor | Orleans |
|---------|:---:|:--:|:--:|:--:|
| In-memory only | ✅ | ✅ | ✅ | ❌ |
| AOT / Trimming | ✅ | ❌ | ❌ | ❌ |
| Event Sourcing | ✅ | ✅ | ❌ | ❌ |
| netstandard2.0 abstractions | ❌ | ✅ | ✅ | ❌ |
| PicoDI integration | ✅ | ❌ | ❌ | ❌ |
| Persist-then-Mutate | ✅ | ❌ | ❌ | ❌ |
| Distributed / Clustering | ❌ | ✅ | ✅ | ✅ |
| Single-threaded per actor | ✅ | ✅ | ✅ | ❌ |
| Packages | 1 (+2 optional) | 8+ | 3+ | 10+ |

---

## License

MIT — see [LICENSE](LICENSE).

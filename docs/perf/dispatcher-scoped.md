# The dispatcher is Scoped, not Transient — and the number is 24 bytes

Lane `perf/dispatcher-scoped`, base `bbfc77f`. One change: the single per-assembly
`ISubscriber<DomainEventEnvelope>` that `PicoActor.Gen` emits is registered **Scoped** instead of
Transient. Handlers are untouched.

## Why it is safe

The dispatcher is the one registration whose entire state is the scope it was resolved from:

```csharp
internal sealed class EnvelopeDispatcher_<asm> : ISubscriber<DomainEventEnvelope>
{
    private readonly ISvcScope _scope;          // the only field, readonly
    public …(ISvcScope scope) => _scope = scope;
    public ValueTask Handle(DomainEventEnvelope envelope, CancellationToken ct) { … }
}
```

- **no mutable state** — nothing accumulated across publishes, so sharing one instance per scope
  cannot leak anything between calls;
- **not `IDisposable`** — Scoped creates an obligation the container would have to honour at scope
  disposal; there is nothing to honour;
- **`_scope` is the scope it came from either way** — a Transient instance resolved from scope S and
  a Scoped instance resolved from S hold the same reference, so resolution behaves identically.

That was the acceptance test for changing it: had any of the three been false, Transient would have
had to stay.

## The measurement

`tests/PicoActor.Perf/Perf.N32` (32 distinct event types, one handler, `publish_hit`, 100k
iterations), same binary layout, only the generator's lifetime changed:

| | before (Transient) | after (Scoped) |
|---|---:|---:|
| **`alloc_b` per publish** | **192 B** | **168 B** |
| Runs | 192 / 192 / 192 | 168 / 168 / 168 |

**−24 B/publish (−12.5 %), bitexact across three runs.** Allocation is the claim here because it
is deterministic on this machine; the clock is not.

Timing, three alternating rounds (median of 5x100k per process) — **neutral**:

| round | before | after |
|---|---:|---:|
| 1 | 814.0 ns | 805.2 ns |
| 2 | 832.5 ns | 827.1 ns |
| 3 | 819.1 ns | 811.3 ns |

The ~1 % differences are inside this machine's +-40 % cross-process noise, so **this change is not
reported as a speed-up**. Per `picohex-perf` §2.3 (fewer allocations is not the same as faster) the
honest claim is the one above: one fewer object per publish.

## Where 24 comes from

An object with a header and one reference field is 24 B on x64. One dispatcher instance per publish
was exactly that. PicoInfra measured **112 → 80 B/op (32 B)** for their base-type bridge with a
single subscriber; the difference is the instance's shape, not a disagreement — their bridge holds a
second field.

This is the number PicoInfra asked for: they had only the single-subscriber case and no 32-bridge
measurement. The saving does **not** scale with N, because there has been exactly ONE transport
subscriber since the O(1) dispatch change — the deleted cost is one instance per publish, not N.

## What did not change

- **Handlers keep `Reg<T>` (Transient).** A handler's lifetime is the consumer's contract; moving it
  would change observable behaviour (per-resolve instances) for a reason that has nothing to do with
  the dispatcher.
- **The generated file grew by 3 lines**: a `RegScoped<T>` helper beside `Reg<T>`, so the descriptor
  is still spelled inside a helper (the anti-regression test now asserts exactly TWO
  `SvcDescriptor.Create(` — one per helper — and exactly ONE `SvcLifetime.Scoped`).
- **437 tests, 0 warnings, `csharpier check .` exit 0.**

## Reproducing

```bash
dotnet build tests/PicoActor.Perf/Perf.N32/PicoActor.Perf.N32.csproj -c Release -o /tmp/before   # base commit
dotnet build tests/PicoActor.Perf/Perf.N32/PicoActor.Perf.N32.csproj -c Release -o /tmp/after    # this commit
for i in 1 2 3; do /tmp/before/PicoActor.Perf.N32.exe; /tmp/after/PicoActor.Perf.N32.exe; done   # read alloc_b
```

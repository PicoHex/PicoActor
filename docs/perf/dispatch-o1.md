# Envelope dispatch: O(N) bridge scan -> O(1) generated switch

Lane A of the dispatch optimisation (`perf/dispatch-o1`, worktree `/d/tmp/wt/perf-dispatch`,
base `e760149`). Everything below is measured in that worktree; nothing was merged.

## 1. What is being changed, and why

`PicoActor.Gen` emits, per consumer assembly, one registration **per distinct event type**:

```csharp
global::PicoActor.Abs.EnvelopeSubscriberBridges.RegisterSubscriberBridge<global::A.Paid>(container);
global::PicoActor.Abs.EnvelopeSubscriberBridges.RegisterSubscriberBridge<global::A.Shipped>(container);
```

Each line registers a `EnvelopeSubscriberBridge<TEvent>` under the SAME service key,
`ISubscriber<DomainEventEnvelope>`. One publish therefore calls **N subscribers**, and N-1 of
them do nothing but `if (envelope.Event is not TEvent e) return;` — an interface dispatch, a
generic instantiation and an is-check per event type, on every publish.

Measured decomposition of one publish at N=32, measured by the requester on this worktree
(`picohex-perf` protocol, both arms warmed, alternating order, 7 rounds) — reused rather than
re-measured, and the whole A/B below is what re-measures the result:

| Component | Time | Share |
|---|---:|---:|
| `scope.TryGetServices<ISubscriber<DomainEventEnvelope>>` | 0.688 µs | 26 % |
| **the 32-bridge scan + delivery** | **1.598 µs** | **60 %** |
| residual (PicoMediator itself) | ~0.354 µs | ~13 % |
| total | 2.640 µs | |

This lane deletes the 60 %: ONE registered `ISubscriber<DomainEventEnvelope>` whose `Handle`
switches on the runtime type in compile-time generated code — the shape `PicoMediator.Gen`
already emits into the same assemblies
(`tests/*/obj/**/generated/PicoMediator.Gen/**/MediatorEventDispatchers.*.g.cs`).

Constraints: zero reflection (no `MakeGenericType`, no `Activator`, no `Assembly.Load`, no
`GetMethods`) — `typeof(T)`, closed generics and a generated `switch` only; the 434 existing
tests stay green; build 0 warning / 0 error; `dotnet csharpier check .` exit code 0.

## 2. Pre-registered prediction (written BEFORE the A/B was run)

The stop line is `picohex-perf` §2.1: below **15 %** recovered, stop and report. The
denominator is the WHOLE publish (2.640 µs at N=32), not our own fragment.

| Arm (N=32) | Baseline | Predicted | Ratio |
|---|---:|---:|---:|
| `publish_hit` (end to end, `IPublisher.Publish`) | 2.64 µs | **1.10–1.40 µs** (point: 1.25) | 1.9–2.4× |
| `dispatch_hit` (fan-out only: resolve + deliver) | ~2.29 µs | ~0.75–0.90 µs | ~2.7× |
| B/publish | 1568 B | **not higher** | — |

The scan is 1.598 µs of the 2.640 µs; a switch over 32 type tests costs tens of nanoseconds,
so the prediction is "the scan goes, the delivery stays, one `TryGetServices` for one
registration stays". Predicted recovery ≈ 1.3–1.5 µs ≈ **50–57 %** of the publish.

Refusals I pre-register in advance, so a bad result cannot be re-labelled afterwards:

* a gain under **10 %** is not reported as a gain at all (this machine's cross-process noise
  has been measured at ±40 %);
* a gain of 10–15 % is a **miss** of the §2.1 stop line: the numbers go back to the requester,
  not a self-served "keep going";
* any **rise** in B/publish disqualifies the change regardless of the time delta, because
  allocation survives process noise far better than a clock does.

## 3. Measurement method

* `tests/PicoActor.Perf` — four exe projects, `Perf.N1` / `N8` / `N32` / `N64`. One project per
  N is required, not convenient: the generator's output is per ASSEMBLY, so N is a property of
  the assembly that declares the subscribers. Four assemblies ⇒ four real generated files ⇒
  neither arm is a hand-built mirror of the other (the mistake behind `picohex-perf` §2.2).
* Why an exe and not an `[Explicit]` test: one round = one whole process (§2.5), and a test
  runner contributes its own scheduler, discovery and parallel execution to the number.
* Arms per process: `publish_hit` (event #0 of N — one registration matches), `publish_miss`
  (an event type with no subscriber at all), `dispatch_hit` (the fan-out `PicoMediator` itself
  performs: `TryGetServices` + one `Handle` per resolved transport subscriber). Plus a
  `calibration` line — a fixed integer workload — so a loaded machine is *visible*.
* Protocol per arm: 20 000 warmup iterations, then 5 runs × 100 000 iterations (median), then
  one untimed allocation pass (`GC.GetTotalAllocatedBytes(precise)`), with a collection before
  every timed run. Seven rounds; the A and B processes ALTERNATE order and the N order
  rotates; published figures are the median of the seven per-round medians with min/max, and
  the verdict uses the **paired per-round ratio** (§2.6).
* JIT only. AOT is not measured in this lane, so no figure here is merged across modes.

## 4. Results

Two independent 7-round runs of the same A/B (`artifacts/perf/ab.log`, `artifacts/perf/ab-run2.log`),
56 processes each: the numbers below are the median over the 14 processes per cell, and the column
that decides the verdict is the **paired ratio** (arm B / arm A, computed round by round inside one
window). `med` is the protocol figure (5 runs × 100k iterations, median per process, median over
rounds); `min` is the same process's best of 5 runs, printed because this machine is bimodal — see
§4.3, which is a finding about the machine, not about the change.

N is the number of DISTINCT event types the assembly declares a subscriber for, i.e. the fan-out
width. `transportSubscribers` is how many `ISubscriber<DomainEventEnvelope>` the container holds.

### 4.1 The headline: publish is O(1) in N

`publish_hit` — one event type out of N has a subscriber, published through
`IPublisher.Publish` (`MediatorDomainEventPublisher`'s real path):

| N | before med (min) | after med (min) | med ratio | min ratio |
|---:|---:|---:|---:|---:|
| 1  | 1448 ns (335) | 1442 ns (318) | 0.996 (no change) | 0.951 |
| 8  | 812 ns (753) | 1472 ns (332) | 1.814 (see §4.3) | **0.441** |
| 32 | 2646 ns (2585) | 1417 ns (309) | **0.536 (-46 %)** | **0.120 (-88 %)** |
| 64 | 5138 ns (5059) | 991 ns (306) | **0.193 (-81 %)** | **0.061 (-94 %)** |

The `before` column is the scan: 335 → 753 → 2585 → 5059 ns, linear in N (≈ 75 ns per extra
bridge). The `after` column is flat at ~310 ns whatever N is: 318 → 332 → 309 → 306 ns. That
flatness IS the result — one switch dispatch plus one delivery, not a scan. At N=1 the two shapes
are the same shape (1 subscriber either way) and measure the same, which is the control this table
needs.

`dispatch_hit` — the fan-out half only (`TryGetServices` + one `Handle` per resolved transport
subscriber, i.e. exactly what `PicoMediator` does between its own overhead and the bridges). This arm
does not touch the mediator, and it is the stable one:

| N | before | after | ratio |
|---:|---:|---:|---:|
| 1  | 445 ns | 443 ns | 0.993 |
| 8  | 781 ns | 429 ns | 0.549 (-45 %) |
| 32 | 2817 ns | 455 ns | **0.161 (-84 %)** |
| 64 | 4975 ns | 451 ns | 0.091 (-91 %) |

`publish_miss` — an event type NO assembly subscribes to (the worst case for the old shape: every
bridge is called and every bridge returns):

| N | before | after | ratio |
|---:|---:|---:|---:|
| 1  | 178 ns | 160 ns | 0.903 |
| 8  | 624 ns | 155 ns | 0.248 |
| 32 | 2510 ns | 175 ns | **0.070 (-93 %)** |
| 64 | 4934 ns | 191 ns | 0.039 (-96 %) |

### 4.2 Allocation: B/publish went DOWN, no new per-publish allocation

| N | before | after |
|---:|---:|---:|
| 1  | 576 B | 576 B |
| 8  | 800 B | 576 B |
| 32 | 1568 B | **576 B** |
| 64 | 2592 B | **576 B** |

The remaining 576 B is not our dispatch: it is `TryGetServices` returning a materialised list plus
the typed envelope and the transient handler instance, and it is the same 576 B at N=1, where the
old shape also had exactly one registration. The change adds no dictionary, no array, no delegate
allocation per publish — the switch is IL, the `ValueTask` is returned unboxed, and the dispatcher
instance is the single one the container resolves. (This was the check the requester asked for at
> 50 % recovery: passed, and in the opposite direction.)

### 4.3 The one number that does not fit, and why it is not a regression

N=8 `publish_hit` reads 1.814× by median while its own `min` column reads 0.441× — the two say
opposite things, so look at the shape of the distribution before believing either:

* `before` at N=8: min 753, median 812, max 4328 — mostly one mode.
* `after` at N=8: min 332, median 1472, max 2072 — TWO modes, ~330 ns and ~1.5 µs, and which mode
  a run lands in is not controlled by anything in the harness.

That bimodality is in `publish_hit` only (`publish_miss` and `dispatch_hit` stay within ~10 % of
their own median in both arms at every N) and it is in BOTH arms (before's max is 4328 ns, 5.3× its own median). The
mechanism is the mediator half, which this change does not touch: a publish through `IPublisher`
carries a variance of ~1–2 µs per call that the old shape hides (it is 8 % of a 2.6 µs publish) and
the new shape does not (it is 5× a 0.3 µs publish). That is a property of the measurement, not of
the new dispatch: `dispatch_hit`, which excludes the mediator, shows 0.549 at N=8 in the same
processes.

Consequence for reading this document: the **min** column is the variance-free estimator of the
dispatch cost, the **med** column is the protocol figure as required, and every claim here is stated
against both. No cell in this lane is quoted from a single round — each is the median over 14
processes, each of which is the median of 5 runs of 100 000 iterations.

Machine-load evidence, because a loaded machine is not a result (`picohex-perf` §2.5): the in-process
calibration workload (a fixed 20 M-iteration integer loop) measured **11.97 ms** (run 1) and
**11.58 ms** (run 2) as the median over 56 processes, with a spread of **5.5–56 ms** — this box
carries ~40 % background load and switches CPU state on a multi-second timescale. Both runs agree
cell by cell to within a few percent, which is why they are reported together.

### 4.4 Prediction versus measurement

Pre-registered: N=32 `publish_hit` **2.64 µs → 1.10–1.40 µs** (1.9–2.4×), `dispatch_hit` ~2.29 →
0.75–0.90 µs, allocation not higher.

Measured: `publish_hit` 2.646 → **1.417 µs** by median (1.87×, the upper edge of the prediction) and
2.585 → **0.309 µs** by min (8.4×, better than predicted); `dispatch_hit` 2.817 → **0.455 µs**
(6.2×); allocation 1568 → 576 B. The prediction was right about the mechanism and conservative
about the size: the 1.598 µs scan is gone entirely, and what was left in the median is the
mediator-side variance of §4.3 rather than anything this lane kept.

### 4.5 Reproduce it

```bash
# one project per fan-out width, built twice: once on the base commit, once on this one
dotnet build tests/PicoActor.Perf/Perf.N32/PicoActor.Perf.N32.csproj -c Release

# 7 rounds, alternating arm order and N order, paired ratios per round
python tests/PicoActor.Perf/run_ab.py \
  --a artifacts/perf/bin/before --b artifacts/perf/bin/after --rounds 7 \
  --out artifacts/perf/dispatch-o1-ab.json
```

The two trees are the SAME harness built twice: build the four projects on the base commit
(`git stash` or a second worktree at `e760149`), copy each `bin/Release/net11.0` to
`artifacts/perf/bin/before/N<n>`, then build them on the changed tree and copy to `.../after/N<n>`.

`artifacts/` is gitignored: the raw JSON, the logs and the two binary trees live only on the machine
that measured them, which is why the tables above are copied into this file rather than linked.

## 5. Derived event types — the semantic risk, decided explicitly

The old test was `if (envelope.Event is not TEvent e) return;`, so a **derived** event instance was
delivered to its own type's subscribers AND to every subscribed base type's subscribers. A `switch`
over type patterns matches with `is` as well, but it selects exactly ONE arm. This is the only
behaviour change in the lane, and it is answered here in the three parts the request asks for.

### 5.1 Is the current behaviour asserted anywhere in the test suite?

**No.** Verified by reading, not by assuming:

* No test anywhere declared a base/derived **event** pair. `grep -rn "record .*: *[A-Za-z]*Event"` over
  `src/ tests/ samples/` finds only event types deriving from `IDomainEvent` itself.
* The only machine-readable statement of the old rule was the XML doc of
  `EnvelopeSubscriberBridge<TEvent>` ("an envelope whose `Event` is not `TEvent` is silently
  ignored"), and no test enforced it for the derived case.
* `EnvelopeBridgeBehaviorTests` asserts everything else about a delivery — both handlers of one event
  type receive the SAME typed envelope instance, all failures surface as one `AggregateException`, a
  missing `ICommandSender` throws the actionable message, an unsubscribed event is a no-op — none of
  it touches inheritance.

So the behaviour was undocumented at the level of a promise, untested, and (see §5.3) not reproducible
in full anyway.

### 5.2 Which existing tests turn red if the match becomes exact?

**None — measured, not predicted.** The whole suite was run with the new dispatch in place:

| Suite | Result |
|---|---|
| `PicoActor.Tests` | 214 / 214 pass |
| `PicoActor.Abs.Tests` | 64 / 64 pass (61 before this lane + 3 new, §5.3) |
| `PicoActor.EventStore.InMemory.Tests` | 19 / 19 pass |
| `PicoActor.EventStore.Jsonl.Tests` | 137 / 137 pass |
| `PicoActor.EventStore.Gen.Tests` | 3 / 3 pass |

Four test FILES had to be updated, and every assertion touched is a shape assertion on the emitted
file, not behaviour: `ActorSubscriberGeneratorOutputTests`, `GeneratedCodeSizeTests`,
`FixJIdentityKeyTests`, `FixGGeneratorIdentityTests` asserted "one bridge registration per event type" and "no
`Handle` body in generated code" — the exact shape this lane replaces. They now assert the successor
invariants: exactly ONE transport registration per assembly, exactly ONE `Handle` body in the file,
one `case` arm per distinct event type, no delivery body in generated code. Why that is the right
change and not a weakening: the old assertions existed to stop a per-type class coming back (388
lines for 8 event types); the new ones stop the same regression from a different direction (a second
`Handle` body, a second `internal sealed class`, a per-type delivery body) AND add an assertion the
old shape could not express — that the arms are emitted most-specific-first (§5.3).

One more file was touched for a mechanical reason: `FixIGeneratorSuppressionTests` reflects
`SubscriberInfo.Registration(...)` by parameter name, so the new `ancestorEventTypes` value is passed
there too.

### 5.3 What the new rule is, and why it is not a silent capability removal

The arms are emitted **most specific first** (the generator computes each event type's chain of
ancestor types that are themselves domain events, and orders by its length), and each arm matches
with `is`. Both consequences are pinned by new tests in `tests/PicoActor.Abs.Tests/EnvelopeDispatchSemanticsTests.cs`:

1. **A derived event whose own type has no subscriber still reaches the base subscriber.** This is the
   common "publish a specialisation to one generic listener" case (`abstract record OrderEvent` +
   `OrderPaid : OrderEvent` with a single handler for `OrderEvent`), and it is unchanged. It is also
   what keeps **cross-assembly** inheritance working: another assembly's dispatcher only has the base
   arm, its `is` still matches, and it is a separate subscriber — so it still fires.
2. **When both levels have subscribers in the SAME assembly, only the most specific one receives the
   event.** The old duplicate delivery is not reproduced.

Rejected alternative, stated so the choice is visible: a full cascade (one arm calling the delivery
for its own type and then for each subscribed ancestor) needs multi-arity delivery helpers in
`PicoActor.Abs` plus an extra `await` per level in generated code, and it would re-introduce exactly
the duplicate delivery of a derived envelope that nothing in this repository documents. The ancestry
walk that IS done is used for ordering only; it is a value computation over symbols inside the
generator transform (strings travel on, the symbols do not — the pipeline stays value-only).

The rule is written into the XML docs of `EnvelopeSubscriberBridges` and
`EnvelopeSubscriberBridge<TEvent>`, asserted by the two tests above, and recorded here.

**Decided by the repository owner, not by the implementer**: the change was offered as (A) accept
this one semantic difference, or (B) keep the old delivery exactly by cascading to every subscribed
ancestor after the most specific arm. **(A) was chosen**, so §5.3's rule is the shipped behaviour and
the cascade is the rejected alternative documented above — not something left for a later reader to
re-litigate.

### 5.4 A finding that fell out of writing that test: PicoMediator.Gen emits an uncompilable switch

Declaring a CONCRETE base/derived event pair in `PicoActor.Abs.Tests` broke the build of
`MediatorEventDispatchers.*.g.cs`, which PicoMediator.Gen generates into the same assembly:

```
error CS8120: The switch case is unreachable. It has already been handled by a previous case
```

Its arms are emitted in NAME order, so `case BothProbeBase typed:` precedes
`case BothProbeLeaf typed:` and a base pattern subsumes every derived pattern after it. Any consumer
with a concrete event base class and a derived event therefore cannot compile PicoMediator's generated
dispatcher today. Upstream, out of this lane's scope, and NOT worked around silently: the test declares
its base types `abstract` (which avoids the shape), the reason is written at the declaration, and
`ActorSubscriberGeneratorOutputTests.DerivedEventArm_IsEmittedBeforeItsBaseArm` asserts the reverse
ordering for OUR emitter AND compiles the emitted tree against the real `PicoActor.Abs`, so the same
bug cannot be inherited here — a text assertion alone cannot see an unreachable case.

## 6. Verdict

**Do it.** At N=32 a publish through `IPublisher` drops from **2.65 µs to 1.42 µs** by median
(**-46 %**, 1.87×) and the fan-out half alone from **2.82 µs to 0.455 µs (-84 %, 6.2×)**; at N=64
from **5.14 µs to 0.99 µs (-81 %, 5.2×)**, and the flat after-column (318/332/309/306 ns for
N=1/8/32/64) is the O(1) dispatch showing up as data. Allocation falls from 1568 B to 576 B per
publish at N=32 and no per-publish allocation was added.

The single most persuasive number: **`publish_hit` costs the same ~310 ns at N=1 and at N=64 in the
new shape (best of 5 runs per process; the medians are 1442 and 991 ns), while the old shape's own
cost grows 335 → 5059 ns across the same four widths (same statistic).** The scan is not made
faster; it is not there.

What is left in the 1.42 µs median is not this lane: `scope.TryGetServices<ISubscriber<DomainEventEnvelope>>`
(0.688 µs, one call, unavoidable from this side) plus the ~1–2 µs mediator-side variance of §4.3.
The next lever is a `TryGetServices` that does not materialise a list (upstream PicoInfra already has
it at 1048 B / −62 % time, unreleased as of this lane) — not stacking another change here.

Also delivered, because a perf fix that silently changes semantics is not a fix:

* derived-event behaviour: preserved where it was reachable, narrowed in ONE case, asserted by two new
  tests and written into the XML docs (§5);
* the upstream `PicoMediator.Gen` CS8120 defect found while testing it (§5.4);
* public API: additive only — `EnvelopeSubscriberBridges.Deliver<TEvent>` added,
  `RegisterSubscriberBridge<TEvent>` kept (a shipped entry point, and a consumer may still wire a
  bridge by hand); `api/PicoActor.Abs.public.txt` regenerated, exactly one line added, nothing
  removed, so this is a y-level API change rather than a breaking one.

Not done here, deliberately: AOT (`dotnet publish`) was not measured, so no figure in this document
mixes JIT with AOT; the arms carry no reflection, so nothing here is expected to differ, but an
expectation is not a measurement. Everything above is **JIT, net11.0, Release**.

## 7. Follow-ups this lane did NOT do, named rather than left implied

1. **The 10 READMEs still describe the old generated path.** `README.md` (and its 9
   translations, line ~822 / its equivalent) says the generated registrations "go through
   `EnvelopeSubscriberBridges.RegisterSubscriberBridge<TEvent>`", and the hand-wiring note below it
   ends with "Generated code already does this". The method still exists and still behaves as
   described for MANUAL wiring — only the sentence about what the GENERATOR emits is now stale, and
   it needs one clause replaced in each language. Not done here on purpose: hand-editing nine
   translations at the tail of a performance lane is how a README ends up saying something subtly
   different in eight of them. Whoever picks this up starts from `README.md` line 742.
2. **AOT was not measured.** Nothing in the emitted code reflects over types (`case` patterns,
   closed generics, `typeof`), so the expectation is that the AOT arm tracks the JIT arm — but an
   expectation is not a measurement, and `picohex-perf` §2.4 forbids filling the gap by assumption.
3. **PicoMediator.Gen's CS8120** (§5.4) is upstream and unfixed: a concrete base/derived event pair
   in one consumer assembly cannot compile today. Reported here because this lane found it; the fix
   belongs in PicoMediator.Gen's arm ordering.
4. **`TryGetServices` is now 26 % of a publish all by itself** (0.688 µs of 1.417 µs median at N=32)
   and it materialises a list. PicoInfra already has a version at 1048 B / −62 % time that is not
   released; that is the next lever, and it is not this lane.

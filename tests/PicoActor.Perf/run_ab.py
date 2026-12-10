#!/usr/bin/env python3
"""Run the envelope-dispatch A/B and print the paired table.

    python tests/PicoActor.Perf/run_ab.py --a artifacts/perf/bin/before --b artifacts/perf/bin/after

Each N is a separate ASSEMBLY (hence a separate process): `--a`/`--b` are directories holding
one built `N1/N8/N32/N64` output tree each - the same harness source built against the two
shapes under comparison.

Measurement discipline this script exists to enforce (picohex-perf sections 2.5 / 2.6):

* one round = one whole process per (arm, N);
* the two arms ALTERNATE order every round (A then B, B then A, ...), because this machine's
  cross-process noise has been measured at +-40 % and a fixed order would hand that noise to
  one arm only;
* the N order also rotates, for the same reason;
* every published figure is the median of the per-round medians, and the run's min/max are
  printed next to it - a single round is never a result;
* the paired ratio (same round, same N, arm B / arm A) is what the verdict uses: a ratio taken
  inside one window carries none of the window's own bias.

The harness prints one JSON line per arm plus a `calibration` line (a fixed integer workload,
so a loaded machine is visible instead of being reported as an improvement).
"""

import argparse
import json
import os
import statistics
import subprocess
import sys

NS = (1, 8, 32, 64)
EXE = "PicoActor.Perf.N{n}"
ARMS = ("publish_hit", "publish_miss", "dispatch_hit")


def exe_path(root, n):
    directory = os.path.join(root, f"N{n}")
    name = EXE.format(n=n)
    candidate = os.path.join(directory, name + (".exe" if os.name == "nt" else ""))
    if not os.path.exists(candidate):
        raise SystemExit(f"not found: {candidate} (build it with dotnet build -c Release)")
    return directory, candidate


def run_one(root, n):
    directory, exe = exe_path(root, n)
    out = subprocess.run(
        [exe], cwd=directory, capture_output=True, text=True, check=True
    ).stdout
    rows = {}
    header = None
    for line in out.splitlines():
        if line.startswith("#"):
            header = line[2:].strip()
            continue
        if not line.startswith("{"):
            continue
        row = json.loads(line)
        rows[row["arm"]] = row
    missing = [a for a in ARMS if a not in rows]
    if missing or "calibration" not in rows:
        raise SystemExit(f"N{n} from {root}: missing arms {missing} in output:\n{out}")
    return {"header": header, "rows": rows}


def median(values):
    return statistics.median(values)


def summarize(per_round):
    values = sorted(per_round)
    return {
        "median": median(values),
        "min": values[0],
        "max": values[-1],
        "rounds": len(values),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--a", required=True, help="output tree of the BASELINE shape")
    ap.add_argument("--b", required=True, help="output tree of the CHANGED shape")
    ap.add_argument("--rounds", type=int, default=7)
    ap.add_argument("--out", default=None, help="write the raw per-round rows here (json)")
    args = ap.parse_args()

    raw = []
    for round_index in range(args.rounds):
        # Rotate the N order, and flip the arm order, per round.
        order = NS[round_index % len(NS):] + NS[: round_index % len(NS)]
        arms = [("a", args.a), ("b", args.b)]
        if round_index % 2 == 1:
            arms.reverse()
        for arm_name, root in arms:
            for n in order:
                result = run_one(root, n)
                record = {
                    "round": round_index,
                    "arm": arm_name,
                    "n": n,
                    "header": result["header"],
                    "calibration_ns": result["rows"]["calibration"]["median_ns"],
                    "metrics": {
                        a: {
                            "median_ns": result["rows"][a]["median_ns"],
                            "min_ns": result["rows"][a]["min_ns"],
                            "max_ns": result["rows"][a]["max_ns"],
                            "alloc_b": result["rows"][a]["alloc_b"],
                            "runs": result["rows"][a]["runs"],
                        }
                        for a in ARMS
                    },
                }
                raw.append(record)
                print(
                    f"round {round_index + 1}/{args.rounds} arm={arm_name} N={n} "
                    + " ".join(
                        f"{a}={record['metrics'][a]['median_ns']:.1f}ns/"
                        f"{record['metrics'][a]['alloc_b']:.0f}B"
                        for a in ARMS
                    ),
                    flush=True,
                )

    if args.out:
        os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
        with open(args.out, "w", encoding="utf-8", newline="") as handle:
            json.dump(raw, handle, indent=1)

    print()
    print("## Paired A/B (median of round medians; min/max over rounds)")
    print()
    for n in NS:
        for arm in ARMS:
            cells = {}
            for arm_name in ("a", "b"):
                values = [
                    r["metrics"][arm]["median_ns"]
                    for r in raw
                    if r["n"] == n and r["arm"] == arm_name
                ]
                allocs = [
                    r["metrics"][arm]["alloc_b"]
                    for r in raw
                    if r["n"] == n and r["arm"] == arm_name
                ]
                cells[arm_name] = (summarize(values), median(sorted(allocs)))
            # Paired ratios, round by round.
            ratios = []
            for round_index in range(args.rounds):
                a = next(
                    r
                    for r in raw
                    if r["n"] == n and r["arm"] == "a" and r["round"] == round_index
                )
                b = next(
                    r
                    for r in raw
                    if r["n"] == n and r["arm"] == "b" and r["round"] == round_index
                )
                ratios.append(b["metrics"][arm]["median_ns"] / a["metrics"][arm]["median_ns"])
            ratio = summarize(ratios)
            print(
                f"N={n} {arm}: "
                f"A {cells['a'][0]['median']:.1f} ns [{cells['a'][0]['min']:.1f}-"
                f"{cells['a'][0]['max']:.1f}] {cells['a'][1]:.0f} B | "
                f"B {cells['b'][0]['median']:.1f} ns [{cells['b'][0]['min']:.1f}-"
                f"{cells['b'][0]['max']:.1f}] {cells['b'][1]:.0f} B | "
                f"B/A {ratio['median']:.3f}x [{ratio['min']:.3f}-{ratio['max']:.3f}] "
                f"rounds={ratio['rounds']} "
                f"-> {(1 - ratio['median']) * 100:.1f}% faster"
            )
    print()
    calib = sorted(r["calibration_ns"] for r in raw)
    print(
        f"calibration (fixed workload, median over {len(calib)} processes): "
        f"{median(calib):.0f} ns [{calib[0]:.0f}-{calib[-1]:.0f}]"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

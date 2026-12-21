"""Verify the paired sample file and print the before/after table."""

import csv
import math
import statistics
import sys

with open(sys.argv[1], newline="") as f:
    rows = list(csv.DictReader(f))
assert len(rows) == 373
print("case | SQL base/head | median ms | P95 ms | head faster")
print("---|---|---|---|---")
for case in ("single", "default", "three", "delayed", "partial", "wide", "stress"):
    group = [r for r in rows if r["case"] == case]
    assert len({r["digest"] for r in group}) == 1
    counts = {r["version"]: int(r["statements"]) for r in group if int(r["pair"]) == -5}
    if case == "stress":
        assert len(group) == 1 and counts == {"head": 11}
        continue
    assert len(group) == 62
    values = []
    for version in ("base", "head"):
        samples = {int(r["pair"]): float(r["ms"]) for r in group if r["version"] == version and r["ms"]}
        assert set(samples) == set(range(30))
        values.append([samples[i] for i in range(30)])
    medians = [statistics.median(v) for v in values]
    p95 = [sorted(v)[math.ceil(0.95 * len(v)) - 1] for v in values]
    wins = sum(old > new for old, new in zip(*values))
    print(f"{case} | {counts['base']}/{counts['head']} | {medians[0]:.2f}/{medians[1]:.2f} | {p95[0]:.2f}/{p95[1]:.2f} | {wins}/30")

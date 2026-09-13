#!/usr/bin/env python3
"""Summarize preserved CSV rows from cargo's raw benchmark output."""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

groups = defaultdict(list)
churn = defaultdict(lambda: [0, 0, 0, 0])
for line in Path(sys.argv[1]).read_text().splitlines():
    if not line.startswith(("time,", "churn,")):
        continue
    row = next(csv.reader([line]))
    kind, n, scenario, round_, method, step, root, before, removed, ns, *counts = row
    # All-expire cost is the first root; later empty roots are represented by n=0.
    if scenario == "all" and step != "0":
        continue
    key = (int(n), scenario, method)
    if kind == "time":
        groups[key].append(int(ns) / 1000)
    else:
        churn[key] = [a + int(b) for a, b in zip(churn[key], counts)]

print("n scenario method samples median_us min_us max_us allocs alloc_bytes frees freed_bytes")
for key, values in groups.items():
    print(*key, len(values), *(f"{x:.3f}" for x in (
        statistics.median(values), min(values), max(values))), *churn[key])

#!/usr/bin/env python3
"""Validate bounded replay JSONL; reconstruct lock/handler critical paths.

Usage: python3 ops/replay-timeline.py PATH [PATH ...]
No third-party dependencies. Requires a complete footer; partial IO files and
failed banks are never treated as complete evidence. Counterfactuals retain the
observed durations/assignment; they are bounds/models, not predicted speedups.
"""
import argparse
import json
import copy
from pathlib import Path

MAX_BYTES = 256 << 20
MAX_TASKS = 8192


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def load(path):
    require(path.suffix == ".jsonl", "unpublished partial file")
    require(path.stat().st_size <= MAX_BYTES, "file exceeds capture cap")
    with path.open() as stream:
        header = json.loads(next(stream))
        require(header["type"] == "header" and header["schema"] == 1, "unknown schema")
        require(header["time_unit"] == "ns_since_capture" and header["native_unit"] == "us", "unknown units")
        tasks = []
        footer = None
        for line in stream:
            row = json.loads(line)
            require(footer is None, "records after footer")
            if row["type"] == "complete":
                footer = row
            else:
                require(row["type"] == "tx" and len(tasks) < MAX_TASKS, "invalid task record/cap")
                require(row["id"] == len(tasks), "tasks must be in dense ledger order")
                tasks.append(row)
        require(footer is not None and footer["tasks"] == header["tasks"] == len(tasks), "incomplete capture")
    return header, tasks


def validate(header, tasks):
    serial = []
    dependencies = [set() for _ in tasks]
    writers, readers = {}, {}
    handlers = {}
    previous_position = (-1, -1)
    for tx in tasks:
        i, stamps = tx["id"], tx["stamps"]
        require(len(stamps) == 13 and all(isinstance(n, int) and n >= 0 for n in stamps), "invalid timestamps")
        require(all(a <= b for a, b in zip(stamps, stamps[1:])), f"stage/commit ordering: {i}")
        require(len(tx["native_us"]) == 8 and all(isinstance(n, int) and n >= 0 for n in tx["native_us"]), "invalid native durations")
        require(0 <= tx["handler"] < header["handlers"], "invalid handler")
        position = (tx["entry"], tx["transaction"])
        require(position > previous_position, "raw coordinates out of order")
        previous_position = position
        seq = tx["serial"]
        require(len(seq) == 3 and seq[0] < seq[1] < seq[2], "transaction serial order")
        serial.extend(zip(seq, (stamps[0], stamps[11], stamps[12])))
        handlers.setdefault(tx["handler"], []).append(i)
        seen = set()
        for key, write in tx["requests"]:
            require(key not in seen and isinstance(write, bool), "duplicate/invalid resolved request")
            seen.add(key)
            if key in writers:
                dependencies[i].add(writers[key])
            if write:
                dependencies[i].update(readers.pop(key, ()))
                writers[key] = i
            else:
                readers.setdefault(key, set()).add(i)
    serial.sort()
    require([s for s, _ in serial] == list(range(1, 3 * len(tasks) + 1)), "serial event gaps/duplicates")
    require(all(a[1] <= b[1] for a, b in zip(serial, serial[1:])), "coordinator clock order")
    for i, parents in enumerate(dependencies):
        for parent in parents:
            require(tasks[parent]["serial"][2] < tasks[i]["serial"][0], f"dependency dispatched before native release: {parent}->{i}")
            require(tasks[parent]["stamps"][12] <= tasks[i]["stamps"][0], "dependency clock order")
    fixed = [set(p) for p in dependencies]
    for chain in handlers.values():
        chain.sort(key=lambda i: tasks[i]["stamps"][1])
        for a, b in zip(chain, chain[1:]):
            require(tasks[a]["stamps"][10] <= tasks[b]["stamps"][1], "handler service overlap")
            fixed[b].add(a)
    return dependencies, fixed


def longest(tasks, parents, weights):
    # Handler assignment may differ from ledger order. Dispatch serial order is
    # a valid topological order for both graphs, verified explicitly here.
    ends, previous = {}, {}
    for i in sorted(range(len(tasks)), key=lambda i: tasks[i]["serial"][0]):
        require(all(p in ends for p in parents[i]), "non-topological dependency")
        parent = max(parents[i], key=lambda p: ends[p], default=None)
        previous[i] = parent
        ends[i] = weights[i] + (ends[parent] if parent is not None else 0)
    last = max(ends, key=ends.get, default=None)
    length = ends[last] if last is not None else 0
    chain = []
    while last is not None:
        chain.append(last)
        last = previous[last]
    return {"ns": length, "tasks": list(reversed(chain))}


def analyze(header, tasks):
    lock, fixed = validate(header, tasks)
    service = [t["stamps"][10] - t["stamps"][1] for t in tasks]
    svm = [t["stamps"][5] - t["stamps"][4] for t in tasks]
    cache = [t["native_us"][0] * 1000 for t in tasks]
    weights = {
        "handler_service": service,
        "svm_call_only": svm,
        "vm_inner_only": [t["native_us"][4] * 1000 for t in tasks],
        "handler_minus_program_cache_counterfactual": [max(0, s - c) for s, c in zip(service, cache)],
        "svm_minus_program_cache_counterfactual": [max(0, s - c) for s, c in zip(svm, cache)],
    }
    paths = {}
    for name, values in weights.items():
        paths[name] = {
            "work_ns": sum(values),
            "lock_dag": longest(tasks, lock, values),
            "fixed_handler_and_lock_dag": longest(tasks, fixed, values),
        }
        paths[name]["width_lower_bound_ns"] = max(paths[name]["lock_dag"]["ns"], sum(values) / header["handlers"])
    by_handler = {}
    for t, duration in zip(tasks, service):
        h = by_handler.setdefault(t["handler"], {"tasks": 0, "service_ns": 0, "svm_ns": 0})
        h["tasks"] += 1
        h["service_ns"] += duration
        h["svm_ns"] += t["stamps"][5] - t["stamps"][4]
    return {
        "slot": header["slot"], "version_tag": header["version_tag"], "tasks": len(tasks),
        "serial_event_order_verified": True,
        "dispatch_to_last_deschedule_ns": max((t["stamps"][12] for t in tasks), default=0) - min((t["stamps"][0] for t in tasks), default=0),
        "dispatch_queue_ns": sum(t["stamps"][1] - t["stamps"][0] for t in tasks),
        "done_channel_ns": sum(t["stamps"][11] - t["stamps"][10] for t in tasks),
        "native_deschedule_ns": sum(t["stamps"][12] - t["stamps"][11] for t in tasks),
        "handlers": by_handler, "paths": paths,
        "interpretation": "Inclusive wall service is not CPU time. Native scopes overlap; cache includes cooperative waits. Counterfactuals do not model changed contention, compilation ownership, admission or handler assignment.",
    }


def self_test():
    """Small deterministic generator: held independent service, read cohort,
    writer and dependent chain. Negative controls corrupt ordering/footer.
    """
    header = {"type": "header", "schema": 1, "tasks": 4, "handlers": 2,
              "slot": 2, "version_tag": "synthetic", "time_unit": "ns_since_capture", "native_unit": "us"}
    tasks = [
        {"type": "tx", "id": 0, "entry": 0, "transaction": 0, "handler": 0,
         "stamps": [0, 1, 2, 3, 4, 8, 9, 10, 11, 12, 13, 14, 15],
         "serial": [1, 3, 4], "requests": [["key", False]], "native_us": [0] * 8},
        {"type": "tx", "id": 1, "entry": 0, "transaction": 1, "handler": 1,
         "stamps": [1, 2, 3, 4, 5, 16, 17, 18, 19, 20, 21, 22, 23],
         "serial": [2, 5, 6], "requests": [["key", False]], "native_us": [0] * 8},
        {"type": "tx", "id": 2, "entry": 2, "transaction": 0, "handler": 0,
         "stamps": list(range(24, 37)), "serial": [7, 8, 9],
         "requests": [["key", True]], "native_us": [0] * 8},
        {"type": "tx", "id": 3, "entry": 2, "transaction": 1, "handler": 1,
         "stamps": list(range(37, 50)), "serial": [10, 11, 12],
         "requests": [["key", False]], "native_us": [0] * 8},
    ]
    result = analyze(header, tasks)
    assert result["paths"]["handler_service"]["lock_dag"]["tasks"] == [1, 2, 3]
    assert result["paths"]["handler_service"]["lock_dag"]["ns"] == 37
    assert result["paths"]["svm_call_only"]["lock_dag"]["ns"] == 13
    for corruption in ("commit", "serial", "dependency", "handler"):
        bad = copy.deepcopy(tasks)
        if corruption == "commit":
            bad[0]["stamps"][9] = 100
        elif corruption == "serial":
            bad[0]["serial"][2] = 3
        elif corruption == "dependency":
            bad[0]["requests"][0][1] = True
        else:
            bad[1]["handler"] = 0
        try:
            analyze(header, bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f"accepted {corruption}")
    # Exercise actual JSONL completeness checks, not only the in-memory graph.
    import tempfile
    with tempfile.TemporaryDirectory(prefix="bm-timeline-analysis-") as directory:
        path = Path(directory) / "synthetic.jsonl"
        lines = [header, *tasks, {"type": "complete", "tasks": len(tasks)}]
        path.write_text("".join(json.dumps(row) + "\n" for row in lines))
        assert analyze(*load(path)) == result
        path.write_text("".join(json.dumps(row) + "\n" for row in lines[:-1]))
        try:
            load(path)
        except ValueError:
            pass
        else:
            raise AssertionError("accepted missing footer")
    print("timeline analysis self-test: passed (critical paths, serial/commit/dependency/handler order, units, incomplete file)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=Path, nargs="*")
    parser.add_argument("--self-test", action="store_true", help="run deterministic generator and negative controls")
    args = parser.parse_args()
    if args.self_test:
        self_test()
    elif not args.paths:
        parser.error("provide JSONL paths or --self-test")
    for path in args.paths:
        try:
            print(json.dumps({"file": str(path), **analyze(*load(path))}))
        except (ValueError, KeyError, TypeError, OSError, StopIteration) as error:
            parser.exit(1, f"{path}: invalid/incomplete timeline: {error}\n")

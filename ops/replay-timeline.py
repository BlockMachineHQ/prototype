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
RUSAGE_FIELDS = ("minflt", "majflt", "nvcsw", "nivcsw")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def load(path):
    require(path.suffix == ".jsonl", "unpublished partial file")
    require(path.stat().st_size <= MAX_BYTES, "file exceeds capture cap")
    with path.open() as stream:
        header = json.loads(next(stream))
        require(header["type"] == "header" and header["schema"] in (1, 2), "unknown schema")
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
    cpu_enabled = header.get("schema") == 2 or "cpu_unit" in header
    if cpu_enabled:
        require(header.get("cpu_unit") == "ns_thread_absolute"
                and header.get("cpu_clock") in ("CLOCK_THREAD_CPUTIME_ID", "unsupported")
                and header.get("cpu_stages") == list(range(1, 11))
                and header.get("cpu_domain_kind") == "rust_thread_id_capture_local"
                and header.get("cpu_probe_unit") == "wall_ns", "unknown CPU provenance/units")
    # Optional extension to schema 2: absent on earlier CPU-only captures, but
    # once declared every task must carry both boundaries, delta and probes.
    rusage_enabled = "rusage" in header
    if rusage_enabled:
        meta = header["rusage"]
        require(header.get("schema") == 2 and isinstance(meta, dict), "invalid rusage schema")
        require(meta.get("source") in ("getrusage(RUSAGE_THREAD)", "unsupported")
                and meta.get("unit") == "count" and meta.get("fields") == list(RUSAGE_FIELDS)
                and meta.get("stages") == [1, 10] and meta.get("domain") == "cpu_domain"
                and meta.get("probe_unit") == "wall_ns"
                and meta.get("boundary") == "after_cpu_probe", "unknown rusage provenance/units")
    domains = {}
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
        if cpu_enabled:
            cpu = tx.get("cpu_stamps")
            require(isinstance(cpu, list) and len(cpu) == 10, "invalid CPU stamps")
            require(all(n is None or (type(n) is int and n >= 0) for n in cpu), "invalid CPU timestamp")
            present = [n for n in cpu if n is not None]
            require(all(a <= b for a, b in zip(present, present[1:])), "CPU task clock reversal")
            require(tx.get("cpu_domain_valid") is True, "CPU crossed thread domains")
            domain = tx.get("cpu_domain")
            require(isinstance(domain, str) and domain.startswith("Some(ThreadId("), "missing CPU thread domain")
            require(domains.setdefault(tx["handler"], domain) == domain, "handler CPU domain changed")
            require(header["cpu_clock"] != "unsupported" or not present, "unsupported CPU data")
            probes = tx.get("cpu_probe_wall_ns")
            require(isinstance(probes, list) and len(probes) == 10
                    and all(type(n) is int and n >= 0 for n in probes), "invalid CPU probe durations")
        else:
            require("cpu_stamps" not in tx, "CPU stamps without provenance")
        if rusage_enabled:
            boundaries = tx.get("rusage_boundaries")
            require(isinstance(boundaries, list) and len(boundaries) == 2, "invalid rusage boundaries")
            for counts in boundaries:
                require(counts is None or (isinstance(counts, list) and len(counts) == 4
                        and all(type(n) is int and 0 <= n <= 2**64 - 1 for n in counts)), "invalid rusage counts")
            expected = None
            if all(c is not None for c in boundaries):
                expected = [b - a for a, b in zip(*boundaries)]
                require(all(n >= 0 for n in expected), "rusage task counter reversal")
            require("rusage_delta" in tx, "missing rusage delta")
            delta = tx["rusage_delta"]
            require(delta is None or (isinstance(delta, list) and len(delta) == 4
                    and all(type(n) is int and n >= 0 for n in delta)), "invalid rusage delta")
            require(delta == expected, "rusage delta disagrees with boundaries")
            require(meta["source"] != "unsupported" or boundaries == [None, None], "unsupported rusage data")
            probes = tx.get("rusage_probe_wall_ns")
            require(isinstance(probes, list) and len(probes) == 2
                    and all(type(n) is int and n >= 0 for n in probes), "invalid rusage probe durations")
        else:
            require(not any(k.startswith("rusage_") for k in tx), "rusage without provenance")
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
        if cpu_enabled:
            # Only one validated thread domain per handler. Never compare CPU
            # origins between handlers (OS TIDs may also be recycled).
            present = [n for i in chain for n in tasks[i]["cpu_stamps"] if n is not None]
            require(all(a <= b for a, b in zip(present, present[1:])), "handler CPU clock reversal")
        if rusage_enabled:
            present = [c for i in chain for c in tasks[i]["rusage_boundaries"] if c is not None]
            require(all(all(x <= y for x, y in zip(a, b)) for a, b in zip(present, present[1:])),
                    "handler rusage counter reversal")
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
    cpu_summary = {"available": False, "complete_tasks": 0}
    if "cpu_unit" in header:
        complete = [all(n is not None for n in t["cpu_stamps"]) for t in tasks]
        cpu_summary.update({
            "clock": header["cpu_clock"], "complete_tasks": sum(complete),
            "probe_wall_ns": sum(sum(t["cpu_probe_wall_ns"]) for t in tasks),
            "probe_samples": 10 * len(tasks),
        })
        # Missing samples cannot be zero-weight vertices: withhold whole-graph
        # CPU paths rather than silently manufacturing a shorter critical path.
        if tasks and all(complete):
            cpu_service = [t["cpu_stamps"][9] - t["cpu_stamps"][0] for t in tasks]
            cpu_svm = [t["cpu_stamps"][4] - t["cpu_stamps"][3] for t in tasks]
            weights["handler_cpu_only_counterfactual_model"] = cpu_service
            weights["svm_cpu_only_counterfactual_model"] = cpu_svm
            cpu_summary.update({
                "available": True,
                "handler_cpu_ns": sum(cpu_service), "handler_wall_ns": sum(service),
                "svm_cpu_ns": sum(cpu_svm), "svm_wall_ns": sum(svm),
                "handler_leftover_wall_ns": sum(service) - sum(cpu_service),
                "svm_leftover_wall_ns": sum(svm) - sum(cpu_svm),
            })
    paths = {}
    for name, values in weights.items():
        paths[name] = {
            "work_ns": sum(values),
            "lock_dag": longest(tasks, lock, values),
            "fixed_handler_and_lock_dag": longest(tasks, fixed, values),
        }
        paths[name]["width_lower_bound_ns"] = max(paths[name]["lock_dag"]["ns"], sum(values) / header["handlers"])
    rusage_summary = None
    if "rusage" in header:
        def counts_on(ids):
            deltas = [tasks[i]["rusage_delta"] for i in ids]
            available = [d for d in deltas if d is not None]
            return {"tasks": len(deltas), "available_tasks": len(available),
                    "counts": dict(zip(RUSAGE_FIELDS, map(sum, zip(*available))))
                    if available and len(available) == len(deltas) else None}

        rusage_summary = {
            "source": header["rusage"]["source"], "unit": "count",
            "all_tasks": counts_on(range(len(tasks))),
            "handler_wall_critical_chains": {
                graph: {"task_ids": paths["handler_service"][graph]["tasks"],
                        **counts_on(paths["handler_service"][graph]["tasks"])}
                for graph in ("lock_dag", "fixed_handler_and_lock_dag")},
            "probe_wall_ns": sum(sum(t["rusage_probe_wall_ns"]) for t in tasks),
            "probe_samples": 2 * len(tasks),
            "interpretation": "Boundary counts include intervening probe effects. Voluntary switches do not necessarily mean locks; involuntary switches do not necessarily mean CPU capacity pressure. Fault/switch counts are neither CPU time nor causal off-CPU duration. Critical chains are selected by handler wall service, not by these counts. Missing boundary evidence withholds counts for the affected aggregate.",
        }
    by_handler = {}
    for t, duration in zip(tasks, service):
        h = by_handler.setdefault(t["handler"], {"tasks": 0, "service_ns": 0, "svm_ns": 0})
        h["tasks"] += 1
        h["service_ns"] += duration
        h["svm_ns"] += t["stamps"][5] - t["stamps"][4]
        if cpu_summary["available"]:
            h["cpu_service_ns"] = h.get("cpu_service_ns", 0) + t["cpu_stamps"][9] - t["cpu_stamps"][0]
            h["cpu_svm_ns"] = h.get("cpu_svm_ns", 0) + t["cpu_stamps"][4] - t["cpu_stamps"][3]
            h["leftover_wall_ns"] = h["service_ns"] - h["cpu_service_ns"]
    return {
        "slot": header["slot"], "version_tag": header["version_tag"], "tasks": len(tasks),
        "serial_event_order_verified": True,
        "dispatch_to_last_deschedule_ns": max((t["stamps"][12] for t in tasks), default=0) - min((t["stamps"][0] for t in tasks), default=0),
        "dispatch_queue_ns": sum(t["stamps"][1] - t["stamps"][0] for t in tasks),
        "done_channel_ns": sum(t["stamps"][11] - t["stamps"][10] for t in tasks),
        "native_deschedule_ns": sum(t["stamps"][12] - t["stamps"][11] for t in tasks),
        "handlers": by_handler, "paths": paths,
        "cpu": cpu_summary,
        "rusage": rusage_summary,
        "interpretation": "Native scopes remain overlapping wall microseconds; cache includes cooperative waits. CPU-only paths are counterfactual models with observed lock edges/handler assignment, not speedup predictions. Leftover wall includes scheduling, locks, faults and clock-boundary/probe skew, not pure IO (small negative residuals are retained). CPU probes measure finite-sample wall overhead only; capture windows are excluded from throughput claims. Counterfactuals do not model changed contention, compilation ownership or admission.",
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
    cpu_header = {**header, "schema": 2, "cpu_unit": "ns_thread_absolute",
                  "cpu_clock": "CLOCK_THREAD_CPUTIME_ID", "cpu_stages": list(range(1, 11)),
                  "cpu_domain_kind": "rust_thread_id_capture_local", "cpu_probe_unit": "wall_ns"}
    cpu_tasks = copy.deepcopy(tasks)
    for t in cpu_tasks:
        # Deliberately unrelated thread origins, with zero a valid CPU sample.
        origin = 1_000_000 * t["handler"] + 100 * (t["id"] // 2)
        t.update(cpu_stamps=[origin + n for n in range(10)],
                 cpu_domain=f"Some(ThreadId({t['handler'] + 1}))", cpu_domain_valid=True,
                 cpu_probe_wall_ns=[2] * 10)
    cpu_result = analyze(cpu_header, cpu_tasks)
    assert cpu_result["cpu"]["handler_cpu_ns"] == 36
    assert cpu_result["cpu"]["svm_cpu_ns"] == 4
    assert cpu_result["cpu"]["probe_wall_ns"] == 80
    assert cpu_result["paths"]["handler_cpu_only_counterfactual_model"]["lock_dag"]["ns"] == 27
    assert cpu_result["paths"]["svm_cpu_only_counterfactual_model"]["fixed_handler_and_lock_dag"]["ns"] == 3
    for corruption in ("reversal", "domain", "cross_thread", "units", "missing", "unsupported", "handler_clock"):
        h, bad = copy.deepcopy(cpu_header), copy.deepcopy(cpu_tasks)
        if corruption == "reversal":
            bad[0]["cpu_stamps"][5] = 0
        elif corruption == "domain":
            bad[2]["cpu_domain"] = "Some(ThreadId(99))"
        elif corruption == "cross_thread":
            bad[0]["cpu_domain_valid"] = False
        elif corruption == "units":
            h["cpu_unit"] = "us"
        elif corruption == "missing":
            del bad[0]["cpu_stamps"]
        elif corruption == "unsupported":
            h["cpu_clock"] = "unsupported"
        else:
            bad[2]["cpu_stamps"] = list(range(10))
        try:
            analyze(h, bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f"accepted CPU {corruption}")
    missing = copy.deepcopy(cpu_tasks)
    missing[0]["cpu_stamps"][2] = None
    unavailable = analyze(cpu_header, missing)
    assert not unavailable["cpu"]["available"]
    assert "handler_cpu_only_counterfactual_model" not in unavailable["paths"]
    no_cpu = copy.deepcopy(cpu_tasks)
    for t in no_cpu:
        t["cpu_stamps"] = [None] * 10
    assert not analyze({**cpu_header, "cpu_clock": "unsupported"}, no_cpu)["cpu"]["available"]
    usage_header = {**cpu_header, "rusage": {
        "source": "getrusage(RUSAGE_THREAD)", "unit": "count", "fields": list(RUSAGE_FIELDS),
        "stages": [1, 10], "domain": "cpu_domain", "probe_unit": "wall_ns", "boundary": "after_cpu_probe"}}
    usage_tasks = copy.deepcopy(cpu_tasks)
    for t in usage_tasks:
        # Thread 1's origin intentionally dwarfs thread 0's later task.
        start = [t["handler"] * 1_000_000 + t["id"] * 100] * 4
        delta = [t["id"] + 1, 0, 2, 3]
        t.update(rusage_boundaries=[start, [a + b for a, b in zip(start, delta)]],
                 rusage_delta=delta, rusage_probe_wall_ns=[7, 9])
    usage_result = analyze(usage_header, usage_tasks)["rusage"]
    assert usage_result["all_tasks"]["counts"] == dict(zip(RUSAGE_FIELDS, [10, 0, 8, 12]))
    assert usage_result["probe_wall_ns"] == 64 and usage_result["probe_samples"] == 8
    for chain in usage_result["handler_wall_critical_chains"].values():
        assert chain["task_ids"] == [1, 2, 3]
        assert chain["counts"] == dict(zip(RUSAGE_FIELDS, [9, 0, 6, 9]))
    for corruption in ("negative", "reversal", "delta", "float", "cross_domain", "handler_domain",
                       "handler_counter", "unsupported", "missing", "units", "undeclared", "schema1"):
        h, bad = copy.deepcopy(usage_header), copy.deepcopy(usage_tasks)
        if corruption == "negative":
            bad[0]["rusage_boundaries"][0][0] = -1
        elif corruption == "reversal":
            bad[1]["rusage_boundaries"][1][0] = 0
        elif corruption == "delta":
            bad[0]["rusage_delta"][0] = 99
        elif corruption == "float":
            bad[0]["rusage_delta"][0] = 1.0
        elif corruption == "cross_domain":
            bad[0]["cpu_domain_valid"] = False
        elif corruption == "handler_domain":
            bad[2]["cpu_domain"] = "Some(ThreadId(99))"
        elif corruption == "handler_counter":
            bad[2]["rusage_boundaries"] = [[0] * 4, [0] * 4]
            bad[2]["rusage_delta"] = [0] * 4
        elif corruption == "unsupported":
            h["rusage"]["source"] = "unsupported"
        elif corruption == "missing":
            del bad[0]["rusage_delta"]
        elif corruption == "units":
            h["rusage"]["unit"] = "ns"
        elif corruption == "undeclared":
            del h["rusage"]
        else:
            h["schema"] = 1
        try:
            analyze(h, bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f"accepted rusage {corruption}")
    for boundary in (0, 1):
        bad = copy.deepcopy(usage_tasks)
        bad[0]["rusage_boundaries"][boundary] = None
        bad[0]["rusage_delta"] = None
        partial = analyze(usage_header, bad)["rusage"]
        assert partial["all_tasks"] == {"tasks": 4, "available_tasks": 3, "counts": None}
        assert partial["handler_wall_critical_chains"]["lock_dag"]["counts"] is not None
    unsupported_header = copy.deepcopy(usage_header)
    unsupported_header["rusage"]["source"] = "unsupported"
    unsupported_tasks = copy.deepcopy(usage_tasks)
    for t in unsupported_tasks:
        t.update(rusage_boundaries=[None, None], rusage_delta=None)
    assert analyze(unsupported_header, unsupported_tasks)["rusage"]["all_tasks"]["counts"] is None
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
        for h, ts in ((cpu_header, cpu_tasks), ({**cpu_header, "cpu_clock": "unsupported"}, no_cpu),
                      (usage_header, usage_tasks), (unsupported_header, unsupported_tasks)):
            path.write_text("".join(json.dumps(row) + "\n" for row in [h, *ts, lines[-1]]))
            assert analyze(*load(path)) == analyze(h, ts)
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

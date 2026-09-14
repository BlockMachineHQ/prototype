#!/usr/bin/env python3
"""Compose/check the local native-cutover dashboard; no Grafana access.

JSON owns retained panel definitions. This file owns layout, supplemental panels
and an emitter-backed coverage index. --write is idempotent; --check fails on
unknown/unemitted metric references. --promql requires promql-parser.
"""

import argparse
import copy
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PATH = Path(__file__).with_name("bm-dashboard.json")
VERSION = 26
DS = {"type": "prometheus", "uid": "${DS_PROMETHEUS}"}
ROWS = [
    "01 · Native progress, roots and input status",
    "02 · Shred buffering and transport",
    "03 · Repair supply and losses",
    "04 · Snapshot acquisition",
    "05 · Every metric — raw evidence explorer",
]
GUIDES = [
    "Compare successful execution work with actual published Bank slots, applied durable root "
    "and signed distance to the supported gossip-tip proxy. Work can include branches/replacements; "
    "processed publication can regress. Phase and input heartbeats are not replay liveness. "
    "Confirmation and gossip tip are not oracle verification. Root application is not a clean checkpoint.",
    "Buffered payloads are not necessarily ready to execute. Window/spill bytes are "
    "shred storage, not account-store memory or process RSS. Completion is not replay.",
    "Requests, responses and completions are different populations, not a joined cohort. "
    "Repair completion does not establish that a replay dependency was unblocked.",
    "Download progress is absent for local archives and clean reuse. Native extraction "
    "shares byte/file/account counters, but does not emit the legacy base-index/mmap gauges.",
    "Raw samples preserve labels; counters are cumulative. Optional metrics may be absent "
    "until first use. Missing data is unknown, not zero. Historical series can outlive their emitters.",
]

# Explicit retained panel library: retiring a producer must be a reviewed change,
# never silently dropping its query during normal regeneration.
GROUPS = [
    [1002, 1080, 1053, 1079, 1028, 1086],
    [1017, 1083, 1063, 1064, 1065, 1045, 1062, 1023, 1068, 1032, 2038],
    [2022, 2023, 1066, 1087, 1033, 1071, 1072, 1035, 1036],
    [1110, 1021, 1022],
    [2019, 2020],
]


def flatten(panels, origin=""):
    for p in panels:
        if p["type"] == "row":
            origin = p["title"]
            yield from flatten(p.get("panels", []), origin)
        else:
            yield p, origin


def metric(name, labels=""):
    return f'{name}{{instance="$instance"{"," + labels if labels else ""}}}'


def panel(pid, title, description, names, counter=False, unit="short"):
    return {
        "id": pid, "type": "timeseries", "title": title, "description": description,
        "datasource": DS,
        "fieldConfig": {"defaults": {"unit": unit, "noValue": "No data",
            "color": {"mode": "palette-classic"},
            "custom": {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 0,
                       "showPoints": "never", "spanNulls": False}}, "overrides": []},
        "options": {"legend": {"displayMode": "table", "placement": "bottom",
                    "showLegend": True, "calcs": ["lastNotNull", "mean"]},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
        "targets": [{"refId": chr(65 + i), "datasource": DS, "editorMode": "code",
                     "expr": f"sum(rate({metric(name)}[$window]))" if counter else f"max({metric(name)})",
                     "legendFormat": label} for i, (label, name) in enumerate(names)],
    }


def native_panels():
    published = [
        (level, metric("bm_native_published_slot", f'commitment="{level}"'))
        for level in ["processed", "confirmed", "finalized"]
    ] + [("applied durable root", metric("bm_native_applied_root_slot"))]
    slots = panel(2208, "Native published Bank slots and applied durable root",
        "Samples follow successful bridge publication (including bootstrap) or actual storage/BankForks root application. "
        "Processed can regress. Confirmed is the actual served Bank, not a higher attested candidate. "
        "During stopped serving, processed/confirmed retain their last publication sample; finalized can still advance. "
        "Root is absent before the first successful application and can differ from finalized. None is an oracle frontier.", [], unit="suffix:slot")
    gaps = panel(2209, "Distance to gossip tip — signed slots",
        "Supported gossip-vote tip proxy minus each actual published slot or applied root. Positive = behind this proxy; "
        "negative = ahead. The tip can be stale or capped: check support and input edge. Neither independent oracle verification "
        "nor contiguous execution coverage. Missing root/publication series remain absent; no zero fallback.", [], unit="suffix:slots")
    for i, (label, expression) in enumerate(published):
        for p, expr in [(slots, f"max({expression})"),
                        (gaps, f"(max({metric('bm_tip_slot')}) > 0) - max({expression})")]:
            p["targets"].append({"refId": chr(65 + i), "datasource": DS, "editorMode": "code",
                                 "expr": expr, "legendFormat": label})
    work = panel(2210, "Successful native execution work (slots/s)",
        "Counter-derived successful native execution/verification and notification-fence completions. "
        "Counts branch/replacement work even if subsequent consensus admission fails; vote selection/reset is not execution. "
        "Compare with published advancement and shrinking tip gaps. Absent before first successful execution; a rate needs multiple samples.",
        [("executed slots/s", "bm_native_executed_slots_total")], True, "suffix:slots/s")
    checkpoint = panel(2211, "Last native checkpoint persistence result",
        "1 only after the backend clean checkpoint commit returns success; 0 on a returned persistence preflight/backend error. "
        "Absent before persistence returns. Root handoff/worker joins do not emit success. Panics or process exit can prevent "
        "a result or final scrape; absence is unknown. This is the last result, not current process health.",
        [("last result", "bm_native_checkpoint_success")])
    checkpoint["type"] = "stat"
    checkpoint["targets"][0]["instant"] = True
    checkpoint["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                             "colorMode": "value", "graphMode": "none", "textMode": "auto"}
    checkpoint["fieldConfig"]["defaults"].pop("custom")
    checkpoint["fieldConfig"]["defaults"]["mappings"] = [{"type": "value", "options": {
        "0": {"text": "PERSISTENCE ERROR", "color": "red"},
        "1": {"text": "CLEAN COMMIT SUCCEEDED", "color": "green"},
    }}]
    return [slots, gaps, work, checkpoint]


def supplemental():
    status = panel(2200, "Input worker heartbeats (/s)",
        "Fixed 30s window. These are input workers, not a native replay heartbeat; absent optional repair is unknown.",
        [(x, f"bm_{x}_heartbeat_total") for x in ["prefilter", "sigverify", "decode", "repair", "votelistener"]], True, "ops")
    for target in status["targets"]:
        target["expr"] = target["expr"].replace("[$window]", "[30s]")
    return {
        0: [status,
            panel(2201, "Input slot markers — not replay publication",
                "Gossip-vote tip and observed shred edge are input proxies. Neither is a processed, confirmed, finalized or verified frontier.",
                [("gossip vote tip", "bm_tip_slot"), ("live shred edge", "bm_ingest_live_tip_slot")], unit="suffix:slot"),
            panel(2202, "Native gossip hand-off losses (/s)",
                "Counts dropped votes, not batches. Native channel pressure/disconnect and native gossip intake capacity rejection share the hand-off counter. Future-bound rejection is separate.",
                [("native hand-off dropped", "bm_votelistener_native_send_dropped_total"),
                 ("vote too far ahead", "bm_votelistener_too_far_ahead_total")], True, "ops")],
        1: [panel(2203, "Input completion work (/s)",
                "Decode and repair completions are payload work, not executed slots or publication progress.",
                [("decode", "bm_decode_completed_total"), ("repair", "bm_repair_completed_total")], True, "ops"),
            panel(2204, "Input transport losses (/s)", "Loss at separate bounded hand-offs; not additive unique packet loss.",
                [(x, f"bm_{x}_total") for x in ["shred_receive_dropped", "prefilter_forward_dropped",
                    "sigverify_forward_dropped", "decode_completion_dropped", "repair_completion_dropped"]], True, "ops"),
            panel(2205, "Sibling-version input work (/s)",
                "Sibling-version shred/window events, not native execution or identity dispositions.",
                [(x, f"bm_shred_sibling_{x}_total") for x in ["shreds", "slots", "completions", "drops", "promotions"]], True, "ops"),
            panel(2206, "Rejected and redundant input (/s)",
                "Input-stage rejection/redundancy counters; populations can overlap across stages.",
                [(x, f"bm_{x}_total") for x in ["decode_duplicate", "decode_parse_errors",
                    "prefilter_slot_above_window", "sigverify_already_discarded"]], True, "ops")],
        3: [panel(2207, "Bootstrap lifecycle flags", "Explicit executable lifecycle flags, not worker heartbeats or replay progress.",
                [("{{stage}}", "bm_stage_active")])],
    }


def compose(original):
    d = copy.deepcopy(original)
    library = {p["id"]: p for p, _ in flatten(d["panels"])}
    extra = supplemental()
    # Preserve stage labels instead of collapsing the lifecycle flags together.
    extra[3][0]["targets"][0]["expr"] = metric("bm_stage_active")
    d["panels"] = []
    y = 0
    for i, title in enumerate(ROWS):
        children = [library[pid] for pid in GROUPS[i]] + extra.get(i, [])
        if i == 0:
            children = native_panels() + children
        row = {"id": 2100 + i, "type": "row", "title": title, "collapsed": i != 0,
               "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}
        y += 1
        for j, p in enumerate(children):
            p["description"] = p.get("description", "").split("\n\nSection guide:\n", 1)[0]
            if j == 0:
                p["description"] += "\n\nSection guide:\n" + GUIDES[i]
            p["gridPos"] = {"x": (j % 2) * 12, "y": y + (j // 2) * 9, "w": 12, "h": 9}
            p["interval"] = "5s"
            p["maxDataPoints"] = 2000
            p["fieldConfig"]["defaults"]["noValue"] = "No data"
        y += ((len(children) + 1) // 2) * 9
        d["panels"].append(row)
        if row["collapsed"]:
            row["panels"] = children
        else:
            d["panels"].extend(children)
    for v in d["templating"]["list"]:
        if v["name"] == "raw_metric":
            v["label"] = "Raw metric (row 05)"
            v["current"] = {"text": "bm_phase", "value": "bm_phase"}
    d.update({"version": VERSION, "title": "BM metrics", "refresh": "5s",
              "description": "BM native execution work, actual commitment Bank publication, applied durable root and checkpoint results, alongside bootstrap, shred storage/ingress, repair and gossip-tip diagnostics. Gossip tip is a proxy, not an independent oracle. Account-store cost and fanout delivery instrumentation remain absent."})
    return d


def without_tests(src):
    # Test modules can precede production functions (shred::sigverify does).
    # Skip balanced bodies, ignoring quoted strings/comments when counting braces.
    pattern = r'#\[cfg\(test\)\](?:\s*#\[[^\n]+\])*\s*mod\s+\w+\s*\{'
    while match := re.search(pattern, src):
        depth = 1
        end = match.end()
        for token in re.finditer(r'"(?:\\.|[^"\\])*"|//[^\n]*|/\*.*?\*/|[{}]', src[end:], re.S):
            if token[0] == "{":
                depth += 1
            elif token[0] == "}":
                depth -= 1
            if depth == 0:
                src = src[:match.start()] + src[end + token.end():]
                break
        else:
            raise AssertionError("unclosed test module")
    return src


def production_sources():
    for base in [ROOT / "lib", ROOT / "bin", ROOT / "fanout"]:
        for path in sorted(base.rglob("*.rs")):
            if "test" in path.stem or "tests" in path.parts:
                continue
            src = without_tests(path.read_text())
            src = re.sub(r"//[^\n]*", "", src)
            yield str(path.relative_to(ROOT)), src


def source_catalog():
    """Lightweight emitter scan, with reviewed native-path exclusions.

    Not a Rust call-graph proof: constants must be unambiguous and dynamic names
    are supported only for the inspected native gossip rejection match.
    """
    sources = dict(production_sources())
    constants = {}
    for src in sources.values():
        for token, name in re.findall(r'const\s+(\w+)\s*:\s*&str\s*=\s*"(bm_[^"]+)"', src):
            constants.setdefault(token, set()).add(name)
    def resolve(token):
        if token.startswith('"'):
            return token.strip('"')
        names = constants.get(token.split("::")[-1], set())
        assert len(names) <= 1, f"ambiguous metric constant: {token}"
        return next(iter(names), None)
    descriptions = {}
    for path, src in sources.items():
        for kind, token in re.findall(r'describe_(counter|gauge|histogram)!\(\s*("bm_[^"]+"|[\w:]+)\s*,', src):
            name = resolve(token)
            if name:
                descriptions[name] = kind
    catalog = {}
    for path, src in sources.items():
        # The legacy snapshot entrypoints remain library code, but main calls
        # snapshot::native. Their base-index/mmap gauges are not runtime telemetry.
        if path == "lib/snapshot/src/lib.rs":
            continue
        for kind, token in re.findall(r'(?<![\w])(counter|gauge|histogram)!\(\s*("bm_[^"]+"|[\w:]+)', src):
            name = resolve(token)
            names = [name] if name else []
            if token == "metric" and path == "lib/replay/src/native_gossip.rs":
                names = re.findall(r'"(bm_votelistener_(?:parse_failed|sigverify_failed|unauthorized|unsupported_epoch|too_far_ahead)_total)"', src)
            for name in names:
                meta = catalog.setdefault(name, {"kind": kind, "sources": set(), "described": name in descriptions})
                assert meta["kind"] == kind
                meta["sources"].add(path)
    return catalog


def references(expr):
    return set(re.findall(r'\b(bm_[a-z][a-z0-9_]+)\b', expr))


def validate(d, require_parser=False):
    try:
        import promql_parser
    except ImportError:
        if require_parser:
            raise SystemExit("Install promql-parser or use uv run --with promql-parser==0.10.0")
        promql_parser = None
    catalog = source_catalog()
    ids, expressions, used = set(), [], set()
    def visit(panels):
        boxes = []
        for p in panels:
            assert p["id"] not in ids, f"duplicate panel id {p['id']}"
            ids.add(p["id"])
            g = p["gridPos"]
            assert 0 <= g["x"] and g["x"] + g["w"] <= 24 and g["h"] > 0
            for q, b in boxes:
                overlap = (g["x"] < b["x"] + b["w"] and b["x"] < g["x"] + g["w"]
                           and g["y"] < b["y"] + b["h"] and b["y"] < g["y"] + g["h"])
                assert not overlap, f"overlap: {p['title']} / {q}"
            boxes.append((p["title"], g))
            visit(p.get("panels", []))
            for t in p.get("targets", []):
                expr = t.get("expr", "")
                if not expr:
                    continue
                expressions.append((p["title"], expr))
                assert not re.search(r'\$__(?:rate_interval|interval|range)', expr)
                for name in references(expr):
                    assert name in catalog, f"no native-path emitter for {name} in {p['title']}"
                    used.add(name)
                    if catalog[name]["kind"] == "counter":
                        assert not re.search(rf'deriv\({name}\b', expr)
                    if catalog[name]["kind"] == "gauge":
                        assert not re.search(rf'(?:rate|increase)\({name}\b', expr)
                if promql_parser:
                    promql_parser.parse(expr.replace("$window", "5m").replace("$instance", "test:9100").replace("$raw_metric", "bm_phase"))
    visit(d["panels"])
    for variable in d["templating"]["list"]:
        for name in references(json.dumps(variable)):
            assert name in catalog, f"unemitted variable metric {name}"
    assert d["uid"] == "bm-substrate" and d["refresh"] == "5s" and d["version"] == VERSION
    assert all(p.get("interval") == "5s" for p, _ in flatten(d["panels"]) if p.get("targets"))
    assert compose(d) == d, "layout is not idempotent; run --write"
    print(f"Validated revision {VERSION}: {len(ids)} panel/row IDs, layout bounds/non-overlap, "
          f"{len(expressions)} queries, {len(used)} emitter-backed metric references; "
          f"PromQL parser={'yes' if promql_parser else 'not run'}.")
    return catalog, expressions


def coverage(catalog, expressions):
    lines = ["# Dashboard metric coverage", "", f"Dashboard revision **{VERSION}**. Generated by "
             "`python3 ops/grafana/dashboard.py --write`.", "",
             "This index requires production emission sites, not just HELP declarations. "
             "The scanner excludes tests and the legacy snapshot entrypoints bypassed by native bootstrap; "
             "it resolves static constants and the inspected native gossip rejection-name match. "
             "It is not a Rust reachability proof or evidence of live samples. Row 05 discovers exported "
             "`bm_*` names; historical series may remain in the datasource after retirement.", "",
             "Native boundary telemetry adds four families / six series: successful executed-slot work, "
             "applied durable root, actual published Bank slot by commitment, and last checkpoint persistence result. "
             "Publication includes bootstrap; processed can regress and processed/confirmed stop updating when serving stops. "
             "Root is absent before first application; checkpoint result is absent before persistence returns. "
             "Account-store cost and fanout delivery instrumentation remain absent. Input activity alone cannot establish replay progress. "
             "Executed-vote oracle coverage and legacy SVM/overlay views are retired; "
             "confirmation must never be interpreted as oracle verification. "
             "Legacy base-index/mmap HELP declarations are not active native-bootstrap emissions.", "",
             "| Metric | Type | Emission source | Dedicated panels (otherwise row 05) |",
             "|---|---|---|---|"]
    for name, meta in sorted(catalog.items()):
        titles = sorted({title for title, expr in expressions if name in references(expr)})
        sources = "; ".join(f"`{s}`" for s in sorted(meta["sources"]))
        lines.append(f"| `{name}` | {meta['kind']} | {sources} | {'; '.join(titles) if titles else 'Raw explorer'} |")
    return "\n".join(lines) + "\n"


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--write", action="store_true")
    args.add_argument("--check", action="store_true")
    args.add_argument("--promql", action="store_true")
    options = args.parse_args()
    d = json.loads(PATH.read_text())
    if options.write:
        d = compose(d)
    catalog, expressions = validate(d, options.promql)
    report = coverage(catalog, expressions)
    report_path = PATH.with_name("metric-coverage.md")
    if options.write:
        PATH.write_text(json.dumps(d, indent=2, ensure_ascii=False) + "\n")
        report_path.write_text(report)
    elif options.check:
        assert report_path.read_text() == report, "metric coverage changed; run --write"


if __name__ == "__main__":
    main()

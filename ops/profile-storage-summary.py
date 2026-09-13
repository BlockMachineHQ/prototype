#!/usr/bin/env python3
"""Attribute existing replay captures; durations are overlapping thread time."""
import argparse
import json
from pathlib import Path
import runpy


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', type=Path)
    parser.add_argument('--role', default='Flush')
    parser.add_argument('--top', type=int, default=5)
    parser.add_argument('--manifest', type=Path, help='Capture manifest when summarizing a raw baseline')
    args = parser.parse_args()
    data = json.loads(args.profile.read_text())
    if 'start' in data:
        if args.manifest is None:
            parser.error('raw baseline requires --manifest for the host clock tick rate')
        manifest = json.loads(args.manifest.read_text())
        analyzer = runpy.run_path(str(Path(__file__).with_name('profile-replay-analyze.py')))
        print(json.dumps(analyzer['metrics_summary'](data, manifest['hz']), indent=2))
        return
    frames = data.get('frames')
    groups = {}
    for key, field in [('scheduler', 'blocked_stacks'), ('cpu', 'stacks')]:
        by_role = {}
        for stack, weight in data[key][field]:
            stack = [frames[i] for i in stack] if frames else stack
            role = stack[0]
            by_role.setdefault(role, []).append((weight, stack[1:]))
        groups[key] = {}
        for role, stacks in by_role.items():
            if args.role not in role:
                continue
            groups[key][role] = {
                'total_seconds': sum(w for w, _ in stacks) / 1e9,
                'fsync_stack_seconds': sum(w for w, s in stacks if any('fsync' in f for f in s)) / 1e9,
                'paging_stack_seconds': sum(w for w, s in stacks if any('filemap_fault' in f for f in s)) / 1e9,
                'io_uring_stack_seconds': sum(w for w, s in stacks if any('io_uring_enter' in f for f in s)) / 1e9,
                'top_stacks': [{'seconds': w / 1e9, 'frames': s}
                               for w, s in sorted(stacks, reverse=True)[:args.top]],
            }
    print(json.dumps(groups, indent=2))


if __name__ == '__main__':
    main()

#!/usr/bin/env bash
# sync-check.sh — RUN ON THE LOCAL DEV MACHINE.
#
# Verifies local == origin == remote host are on the SAME commit before any
# fresh run, so an agent never edits locally while the host runs a stale binary.
# Exit codes: 0 = in sync · 1 = dirty local tree · 2 = local != origin (push!)
# A host != origin mismatch is only a WARNING — fresh-run.sh resets the host to
# origin anyway, so it self-heals; local != origin is fatal (unpushed work).
#
#   bash docs/operations/scripts/sync-check.sh [branch]
set -uo pipefail
BRANCH="${1:-bankhash-retrofit}"
HOST_REPO=/home/sol/prototype

if [ -n "$(git status --porcelain)" ]; then
  echo "FAIL: local working tree is dirty — commit or stash before a fresh run"
  git status --short
  exit 1
fi

git fetch origin "$BRANCH" >/dev/null 2>&1
LOCAL=$(git rev-parse HEAD)
ORIGIN=$(git rev-parse "origin/$BRANCH")
HOST=$(ssh -o ClearAllForwardings=yes snapshot \
        "cd $HOST_REPO && git rev-parse HEAD" 2>/dev/null || echo "UNREACHABLE")

echo "branch = $BRANCH"
echo "local  = $LOCAL"
echo "origin = $ORIGIN"
echo "host   = $HOST"

if [ "$LOCAL" != "$ORIGIN" ]; then
  echo "FAIL: local != origin/$BRANCH — push your commits first (the host pulls origin)"
  exit 2
fi
if [ "$HOST" != "$ORIGIN" ]; then
  echo "WARN: host != origin/$BRANCH — fresh-run.sh will 'git reset --hard origin/$BRANCH' on the host"
fi
echo "SYNC OK"

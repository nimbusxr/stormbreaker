#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Deletes the orchestrator's pod in the middle of runs, on a lab that is up with --ephemeral: its
# database goes with it, and the runs carry on (ADR 0029). For each state given, it waits until a run
# is in it, and deletes the pod then. Run the acceptance suite beside it:
#   examples/lab/scripts/lose.sh traffic cleanup &
#   cd examples/acceptance && axx run
# States: opened (before its gate opens), traffic (the gate is open), traffic-complete, settled, cleanup.
set -euo pipefail
ctx=kind-stormbreaker
url=${STORMBREAKER_ORCHESTRATOR_URL:-http://localhost:18080}
for tool in kubectl curl jq; do command -v "$tool" >/dev/null || { echo "lab: $tool is required" >&2; exit 1; }; done
[[ $# -gt 0 ]] || { echo "lab: lose.sh <state>..." >&2; exit 2; }

for state in "$@"; do
  case $state in
    traffic) of=opened want='.gate.open' ;;
    opened) of=opened want='.gate.open | not' ;;
    *) of=$state want=true ;;
  esac
  echo "lab: waiting for a run in $state" >&2
  run=
  until [[ $run ]]; do
    for id in $(curl -fs -m 2 "$url/runs?state=$of" | jq -r '.runs[].id' 2>/dev/null); do
      if curl -fs -m 2 "$url/runs/$id" | jq -e "select(.state == \"$of\") | $want" >/dev/null 2>&1; then run=$id; break; fi
    done
    [[ $run ]] || sleep 0.05
  done
  kubectl --context "$ctx" -n stormbreaker-lab delete pod -l app=orchestrator --grace-period=0 --force >/dev/null 2>&1
  echo "lab: deleted the orchestrator's pod, with $run in $state" >&2
  kubectl --context "$ctx" -n stormbreaker-lab rollout status deploy/orchestrator --timeout=60s >/dev/null
done

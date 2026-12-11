#!/usr/bin/env bash
# Daily soak record for one UTC day (default: yesterday):
#   runs/shadow/DAY.md           shadow-gap report (orders sent that day)
#   runs/shadow/DAY.replay.txt   the journal still replays identically
#   runs/shadow/DAY.status.json  the soak's status file when this ran
# Reads the journal only; places no orders and needs no keys.
set -euo pipefail
cd "$(dirname "$0")/.."
day="${1:-$(date -u -d yesterday +%F)}"
cfg="${2:-examples/paper/soak.toml}"
bin="${STRATWRIGHT_BIN:-runs/paper/bin/stratwright}"
out=runs/shadow
mkdir -p "$out"
"$bin" shadow "$cfg" --day "$day" --out "$out/$day.md"
"$bin" replay "$cfg" > "$out/$day.replay.txt" 2>&1 || true
cp -f runs/paper/soak.status.json "$out/$day.status.json" 2>/dev/null || true
echo "soak-daily $day: $(head -1 "$out/$day.replay.txt")"

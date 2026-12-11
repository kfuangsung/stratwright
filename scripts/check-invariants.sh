#!/usr/bin/env bash
# Architecture invariants that clippy and the type system cannot express.
#
# The rules: match a CONSTRUCT, not a line shape;
# name the reason in the failure message; and A/B every check (break the
# invariant on purpose, confirm this script fails). A grep that matches
# nothing passes silently, which is the same failure as a test that asserts
# nothing, so every check also asserts that its subject exists.
set -uo pipefail
cd "$(dirname "$0")/.."

fail=0
check() { printf '  %-62s' "$1"; }
ok()    { printf 'ok\n'; }
bad()   { printf 'FAIL\n      %s\n' "$1"; fail=1; }

echo "stratwright invariants"

# ── 1 ─────────────────────────────────────────────────────────────────────────
# The deterministic crates never see a broker SDK, an HTTP client or an async
# runtime (design: "CI ban"). Checked on the resolved dependency graph, so a
# transitive pull-in through some innocent-looking crate fails too.
BANNED='^(alpacars|barter[a-z-]*|reqwest|hyper|tokio|tokio-[a-z-]+|tungstenite|async-std|smol|nautilus[a-z-]*) '
for crate in stratwright-core stratwright-engine stratwright-sim stratwright-options stratwright-strategies stratwright-data; do
  check "$crate: no broker SDK, HTTP or async runtime"
  tree=$(cargo tree -p "$crate" -e normal --prefix none --format '{p}' 2>&1) || { bad "cargo tree failed: $tree"; continue; }
  if ! grep -q "^$crate " <<<"$tree"; then
    bad "cargo tree output does not mention $crate itself: the check is not looking at anything"
  elif hits=$(grep -E "$BANNED" <<<"$tree" | sort -u | tr '\n' ' '); [ -n "$hits" ]; then
    bad "depends on: $hits— the strategy core must run without I/O (design, Crates)"
  else ok; fi
done

# ── 2 ─────────────────────────────────────────────────────────────────────────
# Market data is f64; money is Decimal. The engine converts in exactly one
# place (core num.rs: Price::from_f64 / Qty::from_f64), so an f64 cannot leak
# into the ledger by accident.
check "f64 → Decimal only in Price::from_f64 (core/src/num.rs)"
sites=$(grep -rnE 'Decimal::(try_from|from_f64|from_f64_retain)\b|FromPrimitive|f64::to_decimal' crates/*/src --include=*.rs || true)
if ! grep -q 'crates/core/src/num.rs' <<<"$sites"; then
  bad "the sanctioned conversion in core/src/num.rs was not found: the check is not looking at anything"
elif others=$(grep -v 'crates/core/src/num.rs' <<<"$sites"); [ -n "$others" ]; then
  bad "f64 converted to Decimal outside Price::from_f64: $others"
else ok; fi

# ── 3 ─────────────────────────────────────────────────────────────────────────
# Spikes are throwaway and must never become workspace members (or be
# depended on by one).
check "phase 0 spikes stay out of the workspace"
if members=$(cargo metadata --no-deps --format-version 1 2>/dev/null) && grep -q '/spikes/' <<<"$members"; then
  bad "a crate under spikes/ is part of the workspace"
elif [ -z "$members" ]; then
  bad "cargo metadata failed"
else ok; fi

# ── 4 ─────────────────────────────────────────────────────────────────────────
# Paper runs share an account with whatever else uses it (another bot may).
# stratwright cancels only its own orders, one by one, and never flattens the
# account: bulk cancel and close-all are banned in every crate and spike
# (Alpaca's SDK calls, Kraken's CancelAll / CancelAllOrdersAfter methods).
check "no bulk cancel or close-all calls"
srcs=$(find crates spikes -name '*.rs' -not -path '*/target/*' | wc -l)
if [ "$srcs" -eq 0 ]; then
  bad "no Rust sources found: the check is not looking at anything"
elif hits=$(grep -rnE '\.(cancel_orders|close_all_positions)\s*\(|"CancelAll(OrdersAfter)?"|"cancel_all(_orders_after)?"' crates spikes --include=*.rs --exclude-dir=target); [ -n "$hits" ]; then
  bad "would touch orders or positions stratwright does not own: $hits"
else ok; fi

# ── 5 ─────────────────────────────────────────────────────────────────────────
# Secrets come only from the environment (scripts/paper-env.sh). Live key
# variable names never appear in code, and no key-shaped literal is committed.
check "no live-key names or key-shaped literals in tracked files"
files=$(git ls-files -- ':!docs' ':!scripts/check-invariants.sh' ':!scripts/paper-env.sh' ':!*.lock')
if [ -z "$files" ]; then
  bad "git ls-files returned nothing: the check is not looking at anything"
elif hits=$(grep -nE 'ALPACA_LIVE_|ALPACA_REAL_|\b[PA]K[A-Z0-9]{18,24}\b' $files); [ -n "$hits" ]; then
  bad "live-key name or key-shaped literal: $hits"
else ok; fi

exit $fail

#!/usr/bin/env bash
# Run a command with the Alpaca PAPER keys, and only those.
#
#   scripts/paper-env.sh cargo run -p stratwright-cli -- paper ...
#
# Reads exactly three lines from an env file: ALPACA_PAPER_API_KEY and
# ALPACA_PAPER_SECRET_KEY, exported as APCA_API_KEY_ID / APCA_API_SECRET_KEY,
# and the symbols another bot trades on the same paper account, exported as
# SW_BLOCKED_SYMBOLS so paper strategies leave them alone. Nothing else in
# that file is read, sourced or exported, live keys included. Values never
# reach argv, stdout or a trace: they are exported, then the command is
# exec'd.
#
#   STRATWRIGHT_ENV_FILE     the env file (default: .env at the repo root,
#                            which git ignores)
#   STRATWRIGHT_BLOCKED_KEY  the line holding the blocked symbols (default
#                            SW_BLOCKED_SYMBOLS); comma or space separated
#
# Both may be set in scripts/paper-env.local (git ignores it too), which is
# sourced first when it exists.
set +x
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source=/dev/null
[ -r "$root/scripts/paper-env.local" ] && . "$root/scripts/paper-env.local"

env_file=${STRATWRIGHT_ENV_FILE:-$root/.env}
blocked_key=${STRATWRIGHT_BLOCKED_KEY:-SW_BLOCKED_SYMBOLS}
[ -r "$env_file" ] || { echo "paper-env: cannot read $env_file (set STRATWRIGHT_ENV_FILE)" >&2; exit 2; }
[ $# -gt 0 ] || { echo "usage: paper-env.sh <command> [args...]" >&2; exit 2; }
case $blocked_key in
  *[!A-Za-z0-9_]* | "") echo "paper-env: STRATWRIGHT_BLOCKED_KEY is not a variable name" >&2; exit 2 ;;
esac

read_one() {
  # The last assignment wins, as in a shell; strip CR, surrounding quotes
  # and trailing blanks. Prints the value only into a command substitution.
  local v
  v=$(grep -E "^$1=" "$env_file" | tail -n1 | cut -d= -f2- | tr -d '\r') || true
  v=${v%"${v##*[![:space:]]}"}
  v=${v#\"}; v=${v%\"}; v=${v#\'}; v=${v%\'}
  printf '%s' "$v"
}

APCA_API_KEY_ID=$(read_one ALPACA_PAPER_API_KEY)
APCA_API_SECRET_KEY=$(read_one ALPACA_PAPER_SECRET_KEY)
if [ -z "$APCA_API_KEY_ID" ] || [ -z "$APCA_API_SECRET_KEY" ]; then
  echo "paper-env: ALPACA_PAPER_API_KEY / ALPACA_PAPER_SECRET_KEY missing in $env_file" >&2
  exit 2
fi

# Alpaca paper key ids start with PK, live ones with AK. Refuse anything else.
case $APCA_API_KEY_ID in
  PK*) ;;
  *) echo "paper-env: key id is not a paper key (expected PK prefix); refusing" >&2; exit 3 ;;
esac

# Defence in depth: nothing live leaks in from the calling environment.
unset ALPACA_LIVE_API_KEY ALPACA_LIVE_SECRET_KEY ALPACA_REAL_API_KEY ALPACA_REAL_SECRET_KEY
SW_BLOCKED_SYMBOLS=$(read_one "$blocked_key")
export APCA_API_KEY_ID APCA_API_SECRET_KEY SW_BLOCKED_SYMBOLS
export STRATWRIGHT_MODE=paper
exec "$@"

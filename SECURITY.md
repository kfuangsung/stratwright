# 🔒 Security policy

## Supported versions

| Version | Supported |
|---|---|
| 0.1.x | ✅ |
| < 0.1 | ❌ |

## Reporting a vulnerability

**Please do not open a public issue for security problems.**

Report them privately through GitHub's
[private vulnerability reporting](https://github.com/kfuangsung/stratwright/security/advisories/new)
("Report a vulnerability" on the Security tab). Include:

- what an attacker can do, and under which configuration;
- steps or a proof of concept (paper accounts or mocks only, never a live
  account);
- the version or commit you tested.

You can expect an acknowledgement within 7 days, and an update on the fix
plan within 30 days. Fixed issues are credited in the advisory unless you
prefer otherwise.

## In scope

- Leaks of API keys or secrets (logs, journals, error messages, `Debug`
  output, crash reports).
- Ways to make stratwright send orders it should refuse: getting past the
  paper caps, the `live` gates, the blocked-symbol list, or the rule that it
  cancels only its own orders.
- Journal, config or market-data input that makes the engine misbehave.
- Vulnerable dependencies that are actually reachable.

## Out of scope

- Trading losses from strategy logic or market moves (see
  [DISCLAIMER](DISCLAIMER.md)).
- Issues in Alpaca, Kraken or other venues' own services. Report those to
  the venue.

## Handling your keys

- stratwright reads keys only from the environment. `scripts/paper-env.sh`
  exports paper keys only and refuses anything else.
- If you think a key was exposed, **revoke it at the venue first**, then
  report.

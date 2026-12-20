# ADR-0012: Unattended live starts

- **Status:** Accepted
- **Date:** 2026-12-20
- **Phase:** 5 (amends ADR-0008, decision 3)

## Context
ADR-0008 gates `live` behind a person: `--live`, `STRATWRIGHT_MODE=live`,
a terminal on stdin and stderr, and `TRADE LIVE <account>` typed back on
every start. A deployment run under a supervisor (systemd's
`Restart=on-failure`, a start at boot, a scheduled restart) has no
terminal and no one to type the phrase. After a crash at night, the account
then has no process until someone types it, and a strategy with positions
that must be managed on time (closes at expiry, say) is left without one.

What ADR-0008 protects is that a person consents to this journal, on this
account. It doesn't need the consent repeated on every restart.

## Decision
1. **Consent is given once, at a terminal, and is opt-in.**
   - `live CONFIG --live --allow-unattended` runs the attended start as
     before. Once the phrase is typed, it writes `<journal>.live-consent`,
     mode 0600, atomically.
   - The file holds: the account the keys reached, the journal (absolute,
     its directory's links resolved) and its seed, the config file, the
     SHA-256 of the config's settings as a start sends them, the time, and
     `$USER`.
   - If it can't be written, the start is refused. Only that interactive
     path writes the file; deleting it withdraws consent.
   - A plain attended start leaves a consent in place and shows it in the
     banner.
2. **`live CONFIG --live --unattended` needs no terminal, and resumes only
   what was consented to.** It still needs `--live` and
   `STRATWRIGHT_MODE=live`. It is refused, with the reason:
   - If the journal has not begun: an unattended start never begins one.
   - If the consent is missing, others may write it, or it names another
     journal (by path or by seed). The seed survives archiving, so the
     journal's identity does too.
   - If the keys reach another account. This is checked where the phrase
     was, before the adapter is built, so before any order.
   - If the config differs from both:
     - the one the journal runs (its starting config plus every config
       change it journaled, archives included);
     - the one consented to.

     The one exception is a `[[strategy]]` key the registry lets differ
     (`Registry::with_unattended_keys`). That is for data another program
     refreshes in the file, such as a rate or a calendar, which a reload
     would take while the session runs. The whole file still passes the
     registry's check, and the start sends the new values as a reload
     would.
   - If `--seed-state` is given, which is only for a journal's first start.
   - If the journal's last session ended under the operator's kill switch,
     whether it stopped cleanly or crashed (`LiveConfig::keep_kill_switch`).
     This is checked after the replay, before anything is sent or
     journaled. An automatic halt is not refused: as after any crash, it
     resumes in force, and reducing closes still go out under it.
3. **Every unattended start leaves a record.**
   - It shows a banner naming the consent.
   - It sends a notification.
   - It journals a note after the caps record: a config change of comment
     lines, which changes nothing.
4. **`check CONFIG --live --unattended`** runs every check of decision 2
   except two: the account, which needs keys, and the kill switch, which
   needs the replay (the status file's `halted` has it). A monitor can then
   tell whether a restart would be accepted.
5. Everything else in ADR-0008 stands: `connect_live`'s key, host and
   account refusals, the caps, the blocked symbols and the kill switch.
   stratwright's own automation still never runs `live`.

## Alternatives considered
- **Keep live strictly attended,** and page a person when the process is
  down. That leaves positions unmanaged until someone answers, which is
  worse than a restart that only resumes what a person already consented
  to.
- **Pass the phrase through the environment or a file.** Anyone who can
  edit a unit file could then begin a journal or switch accounts. The
  consent instead binds one journal to one account, and can never begin
  anything.
- **Bind the consent to the whole config file's hash.** A program that
  rewrites data keys while the engine is down would then block every
  restart. Hot settings already change without a person, by reload, while
  the session runs. Comparing with the journal's running config keeps the
  same rule at a restart. Settings fixed for a journal's life are already
  bound to it (ADR-0008's restart rules).
- **Clear the kill switch on a clean stop, as attended starts do.** A
  supervisor's scheduled restart is a clean stop. It would turn the kill
  switch into "off at the next restart", with no person involved.

## Consequences
- A supervised deployment can resume after a crash or on a schedule. The
  record shows who consented and when, on every resume.
- To change a strategy's fixed settings, switch accounts, start a new
  journal or clear the kill switch, a person must start the process.
- An unattended start reads the journal's config changes across its
  archives. The archives are hashed anyway to check the chain, and only
  the lines that can hold a config change are parsed.

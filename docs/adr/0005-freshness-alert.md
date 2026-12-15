# ADR 0005: Alert on the oldest file still waiting, not on silence

- Status: accepted, 2026-12-15
- Author: Abigail Arthur

## Context

Nana must hear when the live numbers fall behind: the target is that a landed
file is queryable within 30 s. The feed can also go quiet (no shoppers, or the
generator stopped), and a quiet feed is not a pipeline fault.

## Decision

`ops.ps1 monitor` checks every 5 s. A file is waiting from the moment it lands
in `landing/live` until its batch commits (its name is in `ingest_ledger`).
When the oldest waiting file is older than 30 s, one STALE mail goes to Mailpit;
a STILL STALE reminder follows every 10 minutes while it lasts; one RECOVERED
mail when it is fresh again. Both times come from the Windows clock (landing
time and now), so clock skew with the database does not enter.

The mail says how far behind, how many files wait, the oldest file, whether the
job is running (and how to start it), and that nothing is lost or counted
twice, only late.

## Alternatives

| Option | Why not |
| --- | --- |
| Alert when nothing was committed for 30 s | Fires on every quiet spell of the feed: silence is not staleness. |
| Alert when the streaming job is not running | Misses a running job that falls behind; a stopped job is already caught, because its files start waiting. |
| A mail on every check while stale | One incident becomes dozens of mails; people stop reading them. |
| Alerting inside the Spark job | A stopped or crashed job cannot report itself. |

## Evidence

`evidence/ops/alert_test.txt`: the job was stopped for 98 s while the generator
kept writing. The oldest waiting file reached 33 s at the first check past the
limit and one STALE mail went out (job NOT running), with no repeat while it
lasted; 26 s after the restart the job had caught up and one RECOVERED mail went
out; then 2 minutes of silent feed, no mail. The run reconciles: 4,718 rows
written, 4,718 lines read = 4,676 events + 38 repeats + 4 quarantined.

## Cost if wrong

Detection takes up to threshold + one check (30 + 5 s). A monitor that is not
running sends nothing: run it as a long-lived task next to the job. If Mailpit
(or a real mail server) is down, the monitor prints MAIL NOT SENT and keeps
checking.

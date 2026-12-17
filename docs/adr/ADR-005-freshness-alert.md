# ADR-005: The freshness alert

* Status: accepted
* Date: 2026-12-17
* Related: jobs/freshness_alert.py, runbook.md sections 4-5, `results/alert/`, `results/drill1_rehearsal/timeline.txt`

## Context

Nana wants to hear from the system, not from a shopper, when the numbers stop
being fresh: landed-to-queryable over 30 seconds. An alert that fires every
minute of a flash sale is as useless as none. The only delivery channels
available without new products are the Mailpit inbox (mail), a local webhook
container, or a log.

## Decision

A small checker (`jobs/freshness_alert.py`) runs **beside** the streaming job,
as a separate process, and mails the on-call inbox.

| Setting | Value | Why |
|---|---|---|
| What is measured | the worst landed-to-queryable time among (a) files on disk no batch has committed, by age so far, and (b) files committed since the last check, by final latency | (a) catches a dead or stuck job, which writes nothing and so would never report a slow file; (b) catches a running job that is merely slow |
| Threshold | 30 s | Nana's bar, unchanged |
| Check interval | 10 s | Normal latency is 3-10 s, so 10 s resolves a breach within one check without querying the database more than 6 times a minute |
| Fire | 2 consecutive checks over 30 s | One slow batch (for example the first after a restart) is not a page. Worst-case detection: ~20 s after the first file passes 30 s. Measured: fired 31.5 s after a kill |
| Repeat | every 15 minutes while still firing | A reminder that it is still true, not a stream. A two-hour flash-sale backlog sends at most 9 mails, not 120 |
| Clear | 30 s or under for 60 s without a break, then one RESOLVED mail | Hysteresis: a backlog draining near the line does not flap fire/clear |
| State | `live.alert_state`, `live.alert_log` | A restart of the checker never re-pages or forgets it was firing |
| Second alert | `feed_silent`: no file landed for 2 minutes | The pipeline can be perfectly healthy while the storefront has stopped sending; the numbers are stale all the same |

The mail says what is wrong in Nana's terms (how many seconds behind), who
acts (the data engineer on call), the first command to run, and the runbook
section. The RESOLVED mail tells them to let Nana's team know it is current
again.

## Evidence

During the Drill 1 rehearsal (`results/drill1_rehearsal/timeline.txt`,
`results/alert/drill1_rehearsal_mails.txt`): job killed 10:12:42; FIRING mail
10:13:14 (47 s behind, 16 files waiting); job restarted 10:13:51; backlog
committed by 10:15:25; RESOLVED mail 10:16:44 ("after 3.5 min"). Two mails in
total for the whole incident.

## Alternatives considered

| Alternative | Why it lost | Cost if we had chosen it |
|---|---|---|
| Alert from inside the streaming job | A dead job cannot report that it is dead: exactly the Drill 1 case | Silence during the outage that matters most |
| Fire on the first check over 30 s | Every slow first batch after a restart, or a burst at the start of a sale, would page and clear within a minute | Alert fatigue; on-call learns to ignore it |
| Use only "time since last commit" | Wrong when the feed is quiet (no files, no commits, nothing stale) and blind to a job that commits but is minutes behind | False alarms at night, missed backlogs in a sale |
| Webhook container | Would add a service the brief does not provide; mail reaches a person directly | n/a |
| Log-only alert | Nobody reads a log at 3 a.m. | Detected by a shopper, which is what Nana wants to avoid |

## Consequences

* Good: shown firing and clearing on a real run; one page per incident plus a
  reminder every 15 minutes; survives its own restart.
* Bad: the checker runs in the Spark container. If that whole container dies,
  the job and the checker die together and nothing is sent. Mitigation today:
  `docker compose ps` in the runbook; follow-up action in postmortem.md is to
  move the checker to its own container (or the database host) so it outlives
  the job's container.
* Bad: mail goes to a local catcher in this lab; in production the SMTP host
  and recipient are set by `ALERT_SMTP_HOST` / `ALERT_TO` in the environment.

## Cost if we're wrong

If 2 checks is too slow, an outage is noticed ~10 s later than it could be
(`--confirm-checks`). If 15-minute repeats are too rare, a long incident gets
fewer reminders (`--repeat-minutes`). Both are flags of `.\kk.ps1 alert-start`.

## What would make us revisit it

A real flash sale where the alert fires and clears more than twice in an
hour (flapping), or an incident noticed by a person before the mail arrived.

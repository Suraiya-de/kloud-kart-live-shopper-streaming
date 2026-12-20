# ADR-003: How late data is handled

* Status: accepted
* Date: 2026-12-20
* Related: ADR-002, data_findings.md F-08, `results/diagnosis/profile_e2e_run.json`

## Context

An event can reach us long after it happened. Measured on a 20-minute normal
feed (30,869 distinct events, `arrival_lag_bands_first_copies` in
`results/diagnosis/profile_e2e_run.json`), as the time between the event and
its file landing:

| Arrival delay | Events | Share |
|---|---|---|
| under 1 minute | 29,697 | 96.2% |
| 1 to 30 minutes | 1,044 | 3.4% |
| 30 minutes to 2 hours | 0 | 0% |
| over 2 hours (max 30.0 hours) | 128 | 0.41% |

So there are two populations with an empty gap between them: a "minutes
late" group that never exceeds 24 minutes in the generator's design, and a
"hours late" group of up to 30 hours. 95 events (1 of them a purchase) were
dated the day before the day their file landed, so they change a day that,
for Finance, may already look closed.

Two needs pull in different directions. The live scoreboard is about now: a
minute from yesterday afternoon changing under Nana's eyes is confusing and
useless for acting during a sale. The daily total must match Finance
exactly, so it must include every event however late.

## Decision

1. **Every valid event is stored in `live.events`, however late.** Lateness
   never drops data. Each row records `arrival_lag_s` (landing time minus
   event time).
2. **The live scoreboard counts an event only if it arrived within 30
   minutes** (`counted_live = arrival_lag_s <= 1800`). The decision depends
   only on the row and its file's landing time, not on when the job happened
   to process it, so a replay, a restart or a full rebuild makes exactly the
   same decision every time (unlike a Spark watermark, which depends on the
   processing timeline).
3. **Daily figures come from `live.daily_category`**, built from every stored
   event by its Accra business date; it also shows how many purchases
   arrived too late for the live view (`purchases_arrived_late`).
4. **A day is final 31 hours after it ends** (06:00 Accra time on the second
   day after), covering the measured 30-hour maximum. Until then the figure
   for that day is provisional. This is a recommendation for Finance's
   process; the system does not enforce it.

## Why 30 minutes

It sits in the measured empty gap: it captures the whole minutes-late group
(max under 25 minutes), so 99.6% of events reach the live view, and it
excludes the hours-late group whose minutes are long past. A scoreboard minute
stops changing 30 minutes after it ends, which gives Nana a simple rule: "the
last half hour can still move."

## Alternatives considered

| Alternative | Why it lost | Cost if we had chosen it |
|---|---|---|
| No threshold: the scoreboard accepts everything | Simple and exact, but minutes from up to 30 hours ago keep changing; nothing on the live view is ever settled | Confusion during a sale; no "settled" point to report |
| 10-minute threshold | Cuts into the minutes-late group: part of the 3.4% arriving in 1-30 minutes would be missing from the live view | Live counts visibly lower than the daily total during normal operation |
| Spark watermark + windowed aggregation | Drops late rows from the aggregate based on processing progress, so a replay or a restart after downtime can change which rows count; also needs Spark state, which a restart or a code change can invalidate (ADR-002) | A rebuild could not reproduce the live numbers exactly |
| Drop events older than the threshold entirely | Would lose real purchases from the daily total | Finance mismatch, the thing Nana fears most |

## Consequences

* Good: deterministic, rebuildable (`sql/10_rebuild_scoreboard.sql` applies
  the same rule), and nothing is ever dropped.
* Good: the scoreboard total equals the number of `counted_live` events,
  checked by `jobs/reconcile.py`.
* Bad: the live scoreboard and the daily figure legitimately differ by the
  late arrivals (0.41% of events in the measured run). The view
  `daily_category.purchases_arrived_late` shows the difference so nobody has
  to explain it from memory.
* Bad: if the feed's lateness pattern changes (a new outage mode that delays
  files by 40 minutes), those events silently stop reaching the live view.

## Cost if we're wrong

If 30 minutes is too short, the live view under-counts during a feed delay;
the daily figure is still right. Changing the threshold is one constant
(`LIVE_LAG_LIMIT_S` in `jobs/kk_sink.py`, which `jobs/reconcile.py` reads too),
one `UPDATE live.events SET counted_live = arrival_lag_s <= <new limit>` and a
scoreboard rebuild; no data has to be reloaded.

## What would make us revisit it

Any events landing 30 minutes to 2 hours late (today: 0), or Nana asking for
a scoreboard that must equal the daily total at every moment.

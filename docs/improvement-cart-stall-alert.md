# Improvement beyond the brief: the cart-stall alert

* Status: accepted (improvement chosen by the owner, 2026-12-20)
* Date: 2026-12-20
* Related: `jobs/cart_stall_alert.py`, `jobs/cart_stall_sizing.py`, `jobs/stall_relay.py` (demo only), `results/cart_stall/`, runbook.md section 4b

## Context

Nana's reason for this project is last month's phone-accessories flash sale:
shoppers kept adding to cart without buying, a sign the discount wasn't
enough, and nobody noticed in time to act. A live scoreboard only helps if
someone is looking at the right row at the right moment. The freshness alert
tells the engineer when the numbers are late; nothing told the sales team
when the numbers say "act now".

Measured funnel (the first full 20-minute run, 19 December 2026; scoreboard
totals): 200.4 cart-adds per minute over 4 categories (about 50 per category),
21.7 purchases per 100 cart-adds; per category between 19.7 and 22.9
(`results/cart_stall/sizing.txt`).

## Decision

A second checker beside the job, `jobs/cart_stall_alert.py`, reads only the
live scoreboard once a minute and, per category, mails the sales team when
purchases per 100 cart-adds collapse.

| Setting | Value | Why |
|---|---|---|
| "Now" | purchases per 100 cart-adds over the most recent minutes holding at least **250 cart-adds** (at most 120 minutes back), ignoring the newest 2 minutes | Fewer cart-adds make normal ups and downs look like a stall (table below). Sizing the window by cart-adds, not by minutes, makes the same alert work on a busy sale (about 5 minutes) and on a quiet day at Kloud Kart's real order volume (about 78 minutes). The newest 2 minutes may still be filling |
| "Normal" | the same figure over the 3 hours before the window, **leaving out minutes while this alert was firing**; 21.5 (a default set in the code from an earlier measurement; this machine's first run measured 21.7) until there are 500 cart-adds of history | Each category against its own recent past, so a category that always converts lower is not flagged. Leaving out stalled minutes stops a long stall becoming the new normal (found in an earlier development run, see the evidence section) |
| Fire | now < **50 %** of normal on **2** consecutive checks | Odds table below |
| Clear | now >= **80 %** of normal for **5 minutes** | The gap between 50 % and 80 % stops it flapping while a fix takes effect |
| Repeat | at most **hourly** while still stalled | A two-hour sale gets at most 2 reminders, not 120 |
| Paused | while the freshness alert is firing | If the pipeline is behind, the numbers are incomplete; the engineer is already being told |
| Recipient | `sales-ops@kloudkart.example` (`SALES_ALERT_TO`) | Not the engineer: the fix is a price, a promotion or a broken checkout, not the pipeline |

The mail says which category, the numbers against normal, and the first three
things to check (promotion live and priced as advertised; a test checkout;
prices and delivery fees on the site). State lives in `live.alert_state` and
`live.alert_log`, like the freshness alert, so a restart never re-mails.

### How big must the window be: false-alarm odds

If each cart-add turns into a purchase with the normal probability (0.2172),
a healthy window still sometimes shows fewer than half the usual purchases.
Exact binomial odds, 4 categories, back-to-back windows all day
(`python jobs/cart_stall_sizing.py 0.2172 50.1`, output in `results/cart_stall/sizing.txt`):

| Cart-adds in window | Window at feed rate | False fires per day, fire at 50 % |
|---|---|---|
| 100 | 2.0 min | 5.0 |
| 150 | 3.0 min | 0.61 |
| 200 | 4.0 min | 0.037 (one in 27 days) |
| **250** | **5.0 min** | **0.006 (one in about 170 days)** |
| 300 | 6.0 min | 0.0004 |

250 is the smallest window at which a false alarm is rarer than once a
season (about one in 170 days). Larger windows only slow detection.

## Evidence: two demo runs through the real pipeline

`.\kk.ps1 stall-demo` runs the generator and, for a set stretch, removes
Phones and Accessories purchase rows before they land, so shoppers in that
category still view and add to cart but nobody buys. Everything downstream
(job, scoreboard, alert) is unchanged. Each run used its own database
(`kloudkart_demo`, `kloudkart_demo2`), a 26-minute feed and a stall from
minute 8 to minute 16. Both ran on 20 December 2026 on the machine in
`latency_report.md`; the files are `results/cart_stall/run1_*` and `run2_*`.

**Run 1** (16:10-16:39 UTC, stall 16:18:40-16:26:38):

* Fired **16:25:38**, 7.0 minutes after purchases stopped: 6 purchases from 280 cart-adds (2.1 per 100) against a normal 21.5. One mail (`run1_mails.txt`). The other three categories never fired.
* Resolved **16:38:38**, 12.0 minutes after purchases resumed (the window of the last 5 minutes had to climb back above 80 % of normal and stay there). One mail. Two mails in total for an 8-minute stall.
* Purchases per minute fell from 11-15 to 0-1 and cart-adds stayed near 60 a minute (`run1_phones_by_minute.txt`). The freshness alert never fired; "feed silent" fired at 16:38:38, after the feed ended, which is what it is for.

**Run 2** (16:39-17:09 UTC, stall 16:48:00-16:56:01; the same settings):

* Fired **16:54:56**, 6.9 minutes after purchases stopped: 11 purchases from 269 cart-adds (4.1 per 100). The window that fired it started at 16:47 (`live.alert_log.window_start`).
* "Normal" stayed at 21.5 for the whole stall, so the clear level stayed at 17.2 (80 % of 21.5).
* Resolved **17:08:57**, 12.9 minutes after purchases resumed. Two sales mails in total (`run2_mails.txt`); no other category fired and the freshness alert did not fire.

The two runs agree: detection 6.9-7.0 minutes after purchases stop, all-clear 12-13 minutes after they resume, one mail each way.

**An earlier flaw, found before these runs.** In an earlier development run, before the 19-20 December runs (not repeated), "normal" sank from 21.5 to 10.4 as the stalled minutes entered the 3-hour history, so a stall of a few hours would have become the new normal and the alert would have cleared while shoppers still were not buying. The fix is the `live.alert_log.window_start` column: minutes from the window that fired until the clear are left out of "normal". The two runs above ran with the fix.

**Limitation of this proof:** the runs had only 8-9 minutes of feed before the stall, so "normal" was the default 21.5 in both runs. They show that a stall fires and clears and that stalled minutes no longer drag normal down; they do not show a "normal" learned from hours of history.

## Alternatives considered

* **A fixed 15-minute window.** Simple, but at Kloud Kart's real volume (about 3.2 cart-adds per category per minute) 15 minutes holds about 48 cart-adds: about 13 false alarms a day by the same binomial odds (3.5 % per window, 384 windows). At the feed's volume it is slower than needed.
* **A fixed floor ("below 10 per 100")** instead of each category's own normal. Categories differ (19.7 to 22.9 measured) and a real sale shifts them; a fixed floor is either too loose for one or too tight for another.
* **Alert on cart-adds rising** (a sale starting). Not a problem in itself; the problem is the purchases not following.
* **A dashboard only.** Requires someone to be watching; last month nobody was.

## Consequences

* The sales team gets at most one mail per category per stall, plus an hourly reminder and one all-clear.
* Detection took 6.9-7.0 minutes at the feed's volume in both runs: 2 minutes for the scoreboard to settle, about 5 minutes for the window to fill with stalled minutes, and one confirming check. At real order volume the window is about 80 minutes, so detection takes longer outside a sale; during a flash sale traffic is higher and the window shorter.
* A partial slowdown (purchases down by a quarter) does not fire. That is by design: at these volumes a quarter is within normal variation for a short window.

## Cost if wrong

A missed stall costs what last month cost: a sale that underperforms unseen,
no worse than without the alert. A false alarm costs the sales lead a test
order. Both are cheap compared with the trial's budget moving to a
third-party dashboard.

## Revisit

* After the first real flash sale: compare the alert's timing with what the team saw, and whether 50 % was too strict or too loose.
* If categories are added or split, the default normal (21.5) should be re-measured.

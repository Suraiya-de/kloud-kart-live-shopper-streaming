# ADR-007: The cart-stall alert (improvement beyond the brief)

* Status: accepted (improvement chosen by the owner, 2026-12-17)
* Date: 2026-12-17
* Related: `jobs/cart_stall_alert.py`, `jobs/cart_stall_sizing.py`, `jobs/stall_relay.py` (demo only), `results/cart_stall/`, runbook.md section 4b

## Context

Nana's reason for this project is last month's phone-accessories flash sale:
shoppers kept adding to cart without buying, a sign the discount wasn't
enough, and nobody noticed in time to act. A live scoreboard only helps if
someone is looking at the right row at the right moment. The freshness alert
tells the engineer when the numbers are late; nothing told the sales team
when the numbers say "act now".

Measured funnel (proof run, 10:08-10:26 UTC): 195.8 cart-adds per minute over
4 categories (about 49 per category), 21.48 purchases per 100 cart-adds; per
category between 19.7 and 22.8 (`results/cart_stall/sizing.txt`).

## Decision

A second checker beside the job, `jobs/cart_stall_alert.py`, reads only the
live scoreboard once a minute and, per category, mails the sales team when
purchases per 100 cart-adds collapse.

| Setting | Value | Why |
|---|---|---|
| "Now" | purchases per 100 cart-adds over the most recent minutes holding at least **250 cart-adds** (at most 120 minutes back), ignoring the newest 2 minutes | Fewer cart-adds make normal ups and downs look like a stall (table below). Sizing the window by cart-adds, not by minutes, makes the same alert work on a busy sale (about 5 minutes) and on a quiet day at Kloud Kart's real order volume (about 80 minutes). The newest 2 minutes may still be filling |
| "Normal" | the same figure over the 3 hours before the window, **leaving out minutes while this alert was firing**; 21.5 (measured) until there are 500 cart-adds of history | Each category against its own recent past, so a category that always converts lower is not flagged. Leaving out stalled minutes stops a long stall becoming the new normal (found in demo run 1, below) |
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

If each cart-add turns into a purchase with the normal probability (0.2148),
a healthy window still sometimes shows fewer than half the usual purchases.
Exact binomial odds, 4 categories, back-to-back windows all day
(`python jobs/cart_stall_sizing.py 0.2148 48.95`):

| Cart-adds in window | Window at feed rate | False fires per day, fire at 50 % |
|---|---|---|
| 100 | 2.0 min | 5.8 |
| 150 | 3.1 min | 0.76 |
| 200 | 4.1 min | 0.049 (one in 20 days) |
| **250** | **5.1 min** | **0.004 (one in 250 days)** |
| 300 | 6.1 min | 0.001 |

250 is the smallest window at which a false alarm is rarer than once a
season. Larger windows only slow detection.

## Evidence: two demo runs through the real pipeline

`.\kk.ps1 stall-demo` runs the generator and, for a set stretch, removes
Phones and Accessories purchase rows before they land, so shoppers in that
category still view and add to cart but nobody buys. Everything downstream
(job, scoreboard, alert) is unchanged. Separate database `kloudkart_demo`.

**Run 1** (12:59-13:27 UTC, stall 13:07:21-13:17:24; `results/cart_stall/run1_*`):

* Fired **13:14:19**, 7.0 minutes after purchases stopped: 2 purchases from 282 cart-adds (0.7 per 100) against a normal 21.5. One mail (`run1_mail_fire.txt`). The other three categories never fired.
* Resolved **13:27:20**, 10 minutes after purchases resumed. One mail (`run1_mail_clear.txt`). Two mails in total for a 10-minute stall.
* **Flaw found:** as the stalled minutes entered the 3-hour history, "normal" sank from 21.5 to 10.4 (`run1_alert.log`). A stall lasting a few hours would have become the new normal and the alert would have cleared while shoppers still weren't buying. Fixed by recording the window that fired (`live.alert_log.window_start`) and leaving everything from there until the clear out of "normal".

**Run 2** (after the fix; 13:30-13:56 UTC, stall 13:38:47-13:46:47; `results/cart_stall/run2_*`):

* Fired **13:45:38**, 6.9 minutes after purchases stopped: 8 purchases from 279 cart-adds (2.9 per 100). `live.alert_log.window_start` = 13:38, the start of the window that fired it.
* "Normal" stayed at 21.5 for the whole stall (in run 1 it had sunk to 18.2 by the same point), so the clear level stayed at 17.2 (80 % of 21.5).
* Resolved **13:58:39**, 11.9 minutes after purchases resumed. Two sales mails in total (`run2_mails.txt`); no other category fired.
* Limitation of this proof: with only 8 minutes of history before the stall, "normal" was the measured default in both runs at fire time. Run 2 shows the stalled minutes no longer drag normal down; it does not show a learned normal from hours of history.

## Alternatives considered

* **A fixed 15-minute window.** Simple, but at Kloud Kart's real volume (about 3 cart-adds per category per minute) 15 minutes holds about 47 cart-adds: about 17 false alarms a day by the same binomial odds (4.4 % per window, 384 windows). At the feed's volume it is slower than needed.
* **A fixed floor ("below 10 per 100")** instead of each category's own normal. Categories differ (19.7 to 22.8 measured) and a real sale shifts them; a fixed floor is either too loose for one or too tight for another.
* **Alert on cart-adds rising** (a sale starting). Not a problem in itself; the problem is the purchases not following.
* **A dashboard only.** Requires someone to be watching; last month nobody was.

## Consequences

* The sales team gets at most one mail per category per stall, plus an hourly reminder and one all-clear.
* Detection takes about 7 minutes at the feed's volume: 2 minutes for the scoreboard to settle, about 5 minutes for the window to fill with stalled minutes, and one confirming check. At real order volume the window is about 80 minutes, so detection takes longer outside a sale; during a flash sale traffic is higher and the window shorter.
* A partial slowdown (purchases down by a quarter) does not fire. That is by design: at these volumes a quarter is within normal variation for a short window.

## Cost if wrong

A missed stall costs what last month cost: a sale that underperforms unseen,
no worse than without the alert. A false alarm costs the sales lead a test
order. Both are cheap compared with the trial's budget moving to a
third-party dashboard.

## Revisit

* After the first real flash sale: compare the alert's timing with what the team saw, and whether 50 % was too strict or too loose.
* If categories are added or split, the default normal (21.5) should be re-measured.

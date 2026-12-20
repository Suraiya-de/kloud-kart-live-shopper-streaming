# Memo: live shopper numbers for Kloud Kart

**To:** Nana Adjei, Head of Operations · **From:** Data engineering, cohort_1 · **Date:** 20 December 2026

## What you asked for, and the answer

**You can now see what shoppers are doing within seconds, not the next morning.** Views,
cart-adds, purchases and revenue by category appear in the live scoreboard a median of
about 3 seconds after the storefront sends them. The slowest took 14.4 seconds in our full
20-minute test run (6.6 seconds once the system had warmed up; 7.9 in a repeat run), against
your 30-second target. Last month's phone-accessories sale would have shown carts rising
without purchases while the sale was still on.

**It tells you when to act.** Two kinds of email go out on their own:

* **To your sales team:** "shoppers in this category are adding to cart but not buying",
  with three things to check first (promotion live and priced right, checkout working,
  prices and delivery fees). It compares each category with its own normal rate and writes
  once, not every minute. In two simulated stalls it warned about 7 minutes after
  purchases stopped.
* **To the on-call engineer:** "the live numbers are more than 30 seconds behind", or "the
  storefront has stopped sending". In a rehearsed failure the warning arrived 28 seconds
  after the system was stopped, and the all-clear followed once it caught up.

## Can a re-upload like last month's double your numbers? **No.**

Every shopper action carries its own reference number, and the database accepts each number
once. We re-sent half a 20-minute run (about 16,000 rows): the raw events, every scoreboard
figure and revenue were identical before and after, checked line by line. The scoreboard
only counts actions stored for the first time. Actions arriving more than 30 minutes late
stay off the live board but are kept in the day's totals, so the morning report is complete.

## Is the system you are paying for the right size? **It is bigger than you need.**

Today the storefront sends about 26 actions a second (2.4 times that in a flash sale). The
engine we built on, a large-scale processing tool, kept within 30 seconds up to about 115
times today's volume, which covers your tripling plus a flash sale. A much simpler loader we
also built, with the same safeguards, kept within 30 seconds up to about 300 times today's
volume on about a seventh of the memory. Both run on ordinary hardware. **Our decision:**
keep the larger engine, which is the easier route to a message queue later; the simpler
loader stays tested as a fallback, one command away, with no change to your reports.

## What we found in the feed, in money terms

Eleven purchases priced in pesewas instead of cedis would have nearly tripled revenue. One
in seven purchases is labelled "checkout" and would have been missed. Some lines show
negative quantities. All are corrected or set aside with a reason, and every row is
accounted for.

## What I couldn't verify

* All timings come from one laptop; re-run the test on your production machine (about an
  hour and a half).
* The longest run was 20 minutes. Behaviour over days, including disk space, is planned
  for (old files are moved aside daily) but not observed.
* Reading from a message queue is built but never run end to end, so "easier route" is an
  expectation, not a result.
* The sales warning was tested on a full stop in purchases. A milder slowdown, such as a
  quarter fewer purchases, would not trigger it.
* Seven purchases had a price we could not read; they are counted, but their revenue is not.

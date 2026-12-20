# Memo: live shopper numbers for Kloud Kart

**To:** Nana Adjei, Head of Operations · **From:** Data engineering, cohort_1 · **Date:** 20 December 2026

## What you asked for, and the answer

**You can now see what shoppers are doing within seconds, not the next morning.** Views,
cart-adds, purchases and revenue by category appear in the live scoreboard a median of
about 3 seconds after the storefront sends them, and the slowest took 14.4 seconds in our
full 20-minute test run (6.6 seconds once the system had been running for a minute; 7.9 seconds in a repeat run), against your 30-second target. Had this been running during last month's
phone-accessories sale, your team would have seen carts rising without purchases while the
sale was still on.

**It tells you when to act.** Two kinds of email go out on their own:

* **To your sales team:** "shoppers in this category are adding to cart but not buying."
  It compares the last few minutes of each category with its own normal rate and writes
  once, not every minute, with three things to check first (is the promotion live and
  priced as advertised, can a shopper actually check out, are prices and delivery fees
  right). This is the warning that was missing last month.
* **To the on-call engineer:** "the live numbers are more than 30 seconds behind," or
  "the storefront has stopped sending." In a rehearsed failure the warning arrived 28
  seconds after the system was stopped, and the all-clear followed when it caught up.
  Nobody needs to watch a screen.

## Can a re-upload like last month's double your numbers? **No.**

Every shopper action carries its own reference number, and the database accepts each number
once. We re-sent half a 20-minute run (about 16,000 rows, like the whole-afternoon
re-upload), and the raw events, every scoreboard figure and revenue were identical before
and after, checked line by line. The scoreboard is safe for the same reason: it is only
ever added to from actions stored for the first time. Files that arrive late are handled
the same way. Actions that arrive more than 30 minutes late are left off the live board but
kept in the day's totals, so the morning report stays complete.

## Is the system you are paying for the right size? **It is bigger than you need.**

Today the storefront sends about 26 actions a second (2.4 times that during a flash
sale). We tested to over 600 times today's volume. The engine we built on, a large-scale
processing tool, kept within 30 seconds up to about 115 times today's volume, which covers
your expected tripling plus a flash sale with room to spare. A much simpler loader we also
built does the same job with the same safeguards. It kept within 30 seconds up to about 300 times
today's volume and needs about a seventh of the memory. Both run on ordinary hardware with
no cloud costs. **Our decision:** keep the larger engine. It meets your target with ample room, and it is
the one that moves to a message queue later without a rebuild, which is the rework you want
to avoid. The simpler loader stays tested and ready: if running costs ever matter more than
that, switching takes one command and changes nothing in your reports.

## What we found in the feed, in money terms

The raw feed has problems that would have misled you if taken at face value. Eleven
purchases priced in pesewas instead of cedis would have nearly tripled revenue. One in
seven purchases arrives labelled "checkout" and would have been missed. Some lines show
negative quantities. All of these are now corrected or set aside with a reason, and every
row is accounted for.

## What I couldn't verify

* All timings come from one laptop. Your production machine may be faster or slower, so
  the same test should be re-run there (it takes about an hour).
* The longest continuous run was 20 minutes. Behaviour over days, including disk space,
  is planned for (old files are moved aside daily) but not yet observed.
* The "carts not converting" warning was tested on a simulated sale in which purchases
  stopped. A milder slowdown, such as purchases falling by a quarter, would not trigger it.
* Seven purchases carried a price we could not read. They are counted, but their revenue
  is not.

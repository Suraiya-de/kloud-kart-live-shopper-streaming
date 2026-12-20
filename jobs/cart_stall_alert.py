"""Cart-stall alert: mails the sales team when shoppers in one category keep
adding to cart but stop buying (last month's phone-accessories flash sale).

Reads only the live scoreboard, once a minute, per category:

  now      purchases per 100 cart-adds over the most recent settled minutes,
           going back just far enough to hold at least --min-cart-adds cart-adds
           (a busy sale needs a few minutes, a quiet hour up to --max-window-minutes)
  normal   the same figure for the 3 hours before that window, leaving out any
           minutes this alert was firing for (so a long stall never becomes the
           new normal), or --default-per100 when there is not enough history
           (first hours after a fresh start, or a stall longer than 3 hours)
  fire     now < 50 % of normal on 2 consecutive checks
  clear    now >= 80 % of normal for 5 minutes (the gap stops it flapping)
  repeat   once an hour at most while it stays stalled

Sizes are argued in docs/improvement-cart-stall-alert.md from the measured
funnel. Checks are skipped while the freshness alert is firing: a pipeline
that is behind shows missing minutes, and those are a different problem.

Where it sits: this is a second long-running watchdog, started beside the
streaming job and the freshness alert by the launcher scripts. It reads the
per-minute scoreboard table that the streaming job fills
(live.scoreboard_minute), plus the alert tables (live.alert_state and
live.alert_log). It sends mail to the sales team, not to the data engineer.

Who calls it: nothing imports it; it is started as a program. It imports the
Alert class (the fire / repeat / clear state machine), _now() and send() from
freshness_alert.py, so read the state machine explanation there. What is new
here is how the "bad" reading is decided (conversion against a moving normal)
and the wording of the mails.

Plain-English terms:
  cart-add      a shopper put an item in the basket.
  purchase      a shopper bought. "per100" means purchases per 100 cart-adds.
  conversion    another name for that purchase rate.
  stall         conversion has dropped to well below its normal level.
  hysteresis    different limits for starting and stopping (50 % to fire,
                80 % to clear), so the alert does not flip on and off.
"""
# `from __future__ import annotations` lets type hints like `dict[str, list]`
# work on older Python versions. It has no effect on behaviour.
from __future__ import annotations

# argparse reads command-line options; datetime handles dates and times;
# logging prints timestamped messages; os, sys and time give environment
# variables, exit codes and sleep.
import argparse
import datetime as dt
import logging
import os
import sys
import time

# psycopg talks to PostgreSQL. The next line borrows three things from the
# freshness alert file instead of copying them.
import psycopg
from freshness_alert import Alert, _now, send

# A named logger: every message it prints is labelled "cart_stall_alert".
log = logging.getLogger("cart_stall_alert")

# Minutes this young may still be filling: the pipeline needs up to 30 s and a
# file can hold events from the minute before, so wait two full minutes.
SETTLE_MINUTES = 2

# SQL, in plain words: for every category and minute on the scoreboard, give
# the number of cart-adds and purchases, but only for minutes that are
#   - no older than `back` minutes (the first condition), and
#   - at least `settle` minutes old (the second), so unfinished minutes are
#     left out.
# date_trunc('minute', now()) is "the current time with seconds removed";
# make_interval(mins => N) is "N minutes". Results are grouped by category
# with the newest minute first (DESC = descending). %(back)s and %(settle)s are
# named placeholders that Python fills in safely when the query runs.
_MINUTES = """
SELECT category, minute, cart_adds, purchases
FROM live.scoreboard_minute
WHERE minute >= date_trunc('minute', now()) - make_interval(mins => %(back)s)
  AND minute <  date_trunc('minute', now()) - make_interval(mins => %(settle)s)
ORDER BY category, minute DESC
"""

# Each fire opens a stalled period at the start of the window that fired it;
# the next clear closes it.
# SQL, in plain words: read the alert history (live.alert_log) for the
# cart-stall alerts only, going back `back` minutes, oldest first. For each row:
#   - category: alert_name looks like "cart_stall:Phones"; substr(...) cuts off
#     the first 11 characters ("cart_stall:") to leave the category name.
#   - action: "fire" or "clear" (repeat rows are filtered out).
#   - window_start: when the bad window began, or the log time `at` if that
#     was not recorded (COALESCE picks the first value that is not empty).
#   - at: when the row was logged.
# LIKE 'cart\_stall:%%' means "starts with cart_stall:". The backslash makes the
# underscore a plain underscore (in LIKE a bare _ means "any character") and
# %% is how a literal % is written when placeholders are in use.
_STALLS = """
SELECT substr(alert_name, length('cart_stall:') + 1) AS category, action,
       COALESCE(window_start, at) AS window_start, at
FROM live.alert_log
WHERE alert_name LIKE 'cart\\_stall:%%'
  AND action IN ('fire', 'clear')
  AND at >= now() - make_interval(mins => %(back)s)
ORDER BY at
"""


def stalled_periods(conn, back_minutes: int) -> dict[str, list]:
    """List the time spans in which each category's alert was firing.

    Why it exists: while a stall lasts, its low conversion must not count as
    "normal". Otherwise a long stall would teach the alert that low is normal
    and it would clear itself. measure() uses this list to skip those minutes.

    Inputs:
        conn: open PostgreSQL connection.
        back_minutes: how far back in the alert history to look, for example 302.

    Output: a dictionary (name -> value) from category to a list of
    [start, end] pairs. `end` is None while the stall is still open. Example:
        {"Phones and Accessories": [[10:05, 10:40], [11:20, None]]}

    Side effects: reads live.alert_log only.
    """
    # `dict[str, list]` is a type hint: keys are text, values are lists.
    periods: dict[str, list] = {}
    # `with` opens the cursor and closes it for us afterwards.
    with conn.cursor() as cur:
        cur.execute(_STALLS, {"back": back_minutes})
        # Each row is unpacked (tuple unpacking) into four variables. Rows
        # arrive oldest first, so a "fire" always comes before its "clear".
        for cat, action, window_start, at in cur.fetchall():
            # setdefault returns this category's list, first creating an empty
            # one if the category has not been seen yet.
            p = periods.setdefault(cat, [])
            if action == "fire":
                # A fire opens a new period that has no end yet (None).
                p.append([window_start, None])
            elif p and p[-1][1] is None:
                # A clear closes the latest open period. p[-1] is the last
                # period in the list; [1] is its end slot.
                p[-1][1] = at
    return periods


def measure(conn, args) -> dict[str, dict]:
    """Work out, for each category, the current conversion and its normal level.

    Why it exists: the alert needs two numbers per category to compare:
    "now" (the recent window) and "normal" (the baseline before it).

    Inputs:
        conn: open PostgreSQL connection.
        args: parsed options; uses max_window_minutes, baseline_minutes,
            min_cart_adds, min_baseline_cart_adds and default_per100.

    Output: a dictionary from category to a dictionary of facts, for example
        {"Phones and Accessories": {
            "window_start": 10:15, "window_end": 10:22,   # the window used
            "cart_adds": 260, "purchases": 31,
            "per100": 11.9,       # purchases per 100 cart-adds in the window
            "normal": 21.6,       # usual figure
            "normal_src": "last 180 min without a stall, 900 cart-adds",
            "enough": True}}      # True if the window holds enough cart-adds
    Categories with no rows are left out.

    Side effects: reads live.scoreboard_minute and live.alert_log only.
    """
    # How far back both queries must reach: the longest window, plus the
    # baseline, plus the settle gap.
    with conn.cursor() as cur:
        cur.execute(_MINUTES, {"back": args.max_window_minutes + args.baseline_minutes + SETTLE_MINUTES,
                               "settle": SETTLE_MINUTES})
        rows = cur.fetchall()
    stalls = stalled_periods(conn, args.max_window_minutes + args.baseline_minutes + SETTLE_MINUTES)
    # Group the flat list of rows by category. `by_cat` maps a category to a
    # list of (minute, cart_adds, purchases) tuples, newest minute first
    # (the SQL ordered them that way).
    by_cat: dict[str, list] = {}
    for cat, minute, carts, buys in rows:
        by_cat.setdefault(cat, []).append((minute, carts, buys))
    out = {}
    for cat, mins in by_cat.items():
        # Window: walk back from the newest settled minute until enough cart-adds are seen.
        # mins[0] is the newest row and [0] of that is its minute.
        end = mins[0][0]
        # w_carts / w_buys add up cart-adds and purchases inside the window.
        w_carts = w_buys = 0
        # `start` ends up as the oldest minute included in the window.
        start = end
        for minute, carts, buys in mins:
            # Stop if this minute is already max_window_minutes or more behind
            # the newest one (dividing seconds by 60 gives minutes).
            if (end - minute).total_seconds() / 60 >= args.max_window_minutes:
                break
            # Add this minute to the window (three values updated at once).
            w_carts, w_buys, start = w_carts + carts, w_buys + buys, minute
            # Stop as soon as the window holds enough cart-adds to trust.
            if w_carts >= args.min_cart_adds:
                break
        # A function defined inside another function (a "nested" function).
        # It can see `stalls` from the code around it; `cat=cat` freezes this loop pass's
        # category into the function so it can never pick up a later pass's value.
        def stalled(m, cat=cat):
            """Say whether minute `m` fell inside a stall of this category.

            Input: m, a minute (date and time). Output: True or False.
            A minute counts if some period [a, b] has a <= m and m < b; an
            open period (b is None) has no end. any(...) is True if at least
            one period matches. `for a, b in ...` unpacks each pair.
            stalls.get(cat, []) gives this category's periods, or an empty
            list if it has none. No side effects.
            """
            return any(a <= m and (b is None or m < b) for a, b in stalls.get(cat, []))

        # Baseline: a list comprehension, a compact loop that builds a list.
        # It keeps (cart_adds, purchases) pairs for minutes that are
        #   - older than the window (m < start),
        #   - no more than baseline_minutes before it, and
        #   - not inside a stall.
        base = [(c, b) for m, c, b in mins
                if m < start and (start - m).total_seconds() / 60 <= args.baseline_minutes
                and not stalled(m)]
        # Add up the baseline columns. `for c, _ in base` ignores the second
        # item; `_` is the habit for "a value I do not need".
        b_carts, b_buys = sum(c for c, _ in base), sum(b for _, b in base)
        # Enough baseline history? Then normal = purchases per 100 cart-adds
        # over it; otherwise fall back to the configured default figure.
        # Each branch sets two variables at once (tuple unpacking).
        if b_carts >= args.min_baseline_cart_adds:
            normal, normal_src = (100.0 * b_buys / b_carts,
                                  f"last {args.baseline_minutes} min without a stall, {b_carts} cart-adds")
        else:
            normal, normal_src = args.default_per100, "the default: not enough history yet"
        # Package the facts for this category. window_end is one minute after
        # the newest minute, because a minute row covers 60 seconds. per100 is
        # None when the window has no cart-adds (avoids dividing by zero).
        out[cat] = {
            "window_start": start, "window_end": end + dt.timedelta(minutes=1),
            "cart_adds": w_carts, "purchases": w_buys,
            "per100": round(100.0 * w_buys / w_carts, 1) if w_carts else None,
            "normal": round(normal, 1), "normal_src": normal_src,
            "enough": w_carts >= args.min_cart_adds,
        }
    return out


class CartStall(Alert):
    """The freshness Alert state machine, applied to one category's conversion.

    `class CartStall(Alert)` means CartStall inherits everything from Alert
    (the step() method with fire / repeat / clear) and only changes two
    things: how it is set up, and the wording of the mail (_notify). One
    object is made per category, for example "cart_stall:Phones".
    """

    def __init__(self, category: str, args):
        """Create the alert for one category.

        Inputs:
            category: product category, for example "Phones and Accessories".
            args: parsed options (confirm_checks, repeat_minutes,
                clear_after_minutes).
        Output: none (fills in the new object). Side effects: none.

        super().__init__(...) runs the parent class's set-up. The threshold
        0.0 is a placeholder: main() decides "bad" itself and passes it to
        step() as `over`, so the threshold is never used. Minutes are
        multiplied by 60 to give the seconds the parent expects.
        """
        super().__init__(f"cart_stall:{category}", 0.0, args.confirm_checks,
                         args.repeat_minutes * 60, args.clear_after_minutes * 60)
        self.category = category
        # The latest measure() facts for this category; main() refreshes them
        # before every check so the mail can quote them.
        self.m: dict = {}

    def _notify(self, args, action, value, since, now, detail):
        """Write the sales-team email for a fire, repeat or clear, and send it.

        Replaces Alert._notify (same inputs), so Alert.step() calls this one
        for cart-stall alerts.

        Inputs:
            args: parsed options (mail settings).
            action: "fire", "repeat" or "clear".
            value: purchases per 100 cart-adds (not used; the numbers come
                from self.m).
            since: when the stall began (None if unknown).
            now: the current time.
            detail: extra facts appended to the mail.

        Output: nothing. Side effect: sends one email through send().
        """
        m = self.m
        # Minutes since the stall began, as a whole number; ":.0f" means
        # "no decimals". The `A if condition else B` form gives "n/a" if
        # `since` is missing.
        lasted = f"{(now - since).total_seconds() / 60:.0f} min" if since else "n/a"
        # Format the window as HH:MM-HH:MM; ":%H:%M" is a time format code.
        window = (f"{m['window_start']:%H:%M}-{m['window_end']:%H:%M} UTC (Accra time)"
                  if m else "n/a")
        if action == "clear":
            subject = f"[Kloud Kart live] RESOLVED {self.category}: shoppers are buying again"
            body = [(f"{self.category}: {m['purchases']} purchases per {m['cart_adds']} cart-adds "
                     f"({m['per100']} per 100) in {window}; normal is {m['normal']} per 100."),
                    f"The stall lasted about {lasted}."]
        else:
            # "fire" and "repeat" share one layout; a repeat starts "STILL".
            head = "STILL " if action == "repeat" else ""
            subject = (f"[Kloud Kart live] {head}CART STALL {self.category}: "
                       f"{m['per100']} purchases per 100 cart-adds (normal {m['normal']})")
            body = [
                (f"In {self.category}, shoppers added to cart {m['cart_adds']} times in {window} "
                 f"but bought only {m['purchases']} times: {m['per100']} purchases per 100 cart-adds, "
                 f"against a normal {m['normal']} ({m['normal_src']})."),
                f"Started: {since:%H:%M} UTC" + (f", {lasted} ago." if action == "repeat" else "."),
                "",
                "Who acts: the sales/marketing lead running the category (Nana's team).",
                "First check, in this order:",
                "  1. Is a promotion live in this category, and is the discount what was advertised?",
                "  2. Can a shopper actually check out? Place a test order for one item in the category.",
                "  3. Are prices or delivery fees for the category showing correctly on the site?",
                "The numbers are current: this mail is held back whenever the live feed is behind.",
            ]
        # Join the list of lines into one text with line breaks and send it.
        send(args, subject, "\n".join(body + ["", f"Detail: {detail}"]))


def main() -> int:
    """Start the cart-stall checker and keep checking until it is stopped.

    Why it exists: the program's entry point. Once per check it measures every
    category, decides which are "bad" and hands each to its Alert object.

    Inputs: command-line options, all optional (defaults in brackets):
        --check-seconds (60): time between checks.
        --min-cart-adds (250): cart-adds a window needs to be trusted.
        --max-window-minutes (120): longest window allowed.
        --baseline-minutes (180): how far back "normal" looks.
        --min-baseline-cart-adds (500): history needed to trust "normal".
        --default-per100 (21.5): normal to use when history is thin.
        --fire-ratio (0.5): fire when conversion is below this share of normal.
        --clear-ratio (0.8): clear when it is back above this share.
        --confirm-checks (2): bad checks in a row before firing.
        --clear-after-minutes (5): good time needed to clear.
        --repeat-minutes (60): minutes between reminder mails.
        --smtp-host / --smtp-port / --mail-to / --mail-from: mail settings,
            with defaults from environment variables if set.
    It also needs the PostgreSQL connection variables (PGHOST and so on).

    Output: the loop never ends normally, so it never returns. (`return`
    values are exit codes; 0 means success.)
    Side effects: database writes, emails, log output, sleeping.
    """
    # argparse: declare each option with add_argument; parse_args() reads what
    # was typed and fills `args`, for example args.check_seconds.
    ap = argparse.ArgumentParser()
    ap.add_argument("--check-seconds", type=float, default=60.0)
    ap.add_argument("--min-cart-adds", type=int, default=250)
    ap.add_argument("--max-window-minutes", type=int, default=120)
    ap.add_argument("--baseline-minutes", type=int, default=180)
    ap.add_argument("--min-baseline-cart-adds", type=int, default=500)
    ap.add_argument("--default-per100", type=float, default=21.5)
    ap.add_argument("--fire-ratio", type=float, default=0.5)
    ap.add_argument("--clear-ratio", type=float, default=0.8)
    ap.add_argument("--confirm-checks", type=int, default=2)
    ap.add_argument("--clear-after-minutes", type=float, default=5.0)
    ap.add_argument("--repeat-minutes", type=float, default=60.0)
    ap.add_argument("--smtp-host", default=os.environ.get("ALERT_SMTP_HOST", "mailpit"))
    ap.add_argument("--smtp-port", type=int, default=int(os.environ.get("ALERT_SMTP_PORT", "1025")))
    ap.add_argument("--mail-to", default=os.environ.get("SALES_ALERT_TO", "sales-ops@kloudkart.example"))
    ap.add_argument("--mail-from", default=os.environ.get("ALERT_FROM", "live-pipeline@kloudkart.example"))
    args = ap.parse_args()
    # Send log lines to standard output with a timestamp, level and logger
    # name. Setting converter to gmtime makes the timestamps UTC.
    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.Formatter.converter = time.gmtime

    # autocommit=True: each SQL statement is saved at once, unless we open
    # our own transaction (as Alert.step does). Connection settings come from
    # PG* environment variables.
    conn = psycopg.connect(application_name="kloudkart-cart-stall-alert", autocommit=True)
    # One CartStall object per category, created the first time the category
    # appears and then reused, so the in-memory bad-checks-in-a-row count
    # carries over from one check to the next.
    alerts: dict[str, CartStall] = {}
    log.info("checking every %.0f s; fire below %.0f%% of normal, clear at %.0f%%; mail to %s",
             args.check_seconds, args.fire_ratio * 100, args.clear_ratio * 100, args.mail_to)
    while True:
        started = _now()
        with conn.cursor() as cur:
            # SQL: read the saved firing flag of every alert. dict(...) turns
            # the (alert_name, firing) rows into a dictionary such as
            # {"freshness": False, "cart_stall:Phones": True}.
            cur.execute("SELECT alert_name, firing FROM live.alert_state")
            state = dict(cur.fetchall())
        # state.get("freshness") is None or False when the alert is quiet.
        if state.get("freshness"):
            # Pause: a delayed pipeline shows missing minutes, which look like
            # a stall but are a different problem.
            log.info("freshness alert is firing; cart-stall checks paused")
        else:
            # sorted(...) gives a stable category order. .items() yields
            # (category, facts) pairs, unpacked into `cat` and `m`.
            for cat, m in sorted(measure(conn, args).items()):
                # Fetch this category's alert, creating it on first sight.
                a = alerts.setdefault(cat, CartStall(cat, args))
                # Give the alert the latest facts so its mail can quote them.
                a.m = m
                # Too few cart-adds to judge: skip this category this time
                # (the bad-checks-in-a-row count is left untouched).
                if not m["enough"]:
                    continue
                firing = state.get(a.name, False)
                # Hysteresis: a firing alert stays bad until conversion is back to 80 % of normal.
                # The fire limit is 50 % of normal; once firing, the limit
                # rises to 80 %. So conversion must climb well above the
                # level that caused the alert before it counts as good.
                limit = m["normal"] * (args.clear_ratio if firing else args.fire_ratio)
                # "Bad" this check means conversion is below the limit.
                over = m["per100"] < limit
                # Facts for the mail and the log (f-string: {x:.1f} means one
                # decimal place; {t:%H:%M} formats a time as hours:minutes).
                detail = (f"window {m['window_start']:%H:%M}-{m['window_end']:%H:%M} "
                          f"cart_adds={m['cart_adds']} purchases={m['purchases']} per100={m['per100']} "
                          f"normal={m['normal']} limit={limit:.1f}")
                # Hand the reading to the state machine (Alert.step in
                # freshness_alert.py): it decides fire / repeat / clear / nothing.
                a.step(conn, args, m["per100"], detail, over=over, window_start=m["window_start"])
                log.info("%s %s", cat, detail)
        # Sleep for what is left of the check interval, so checks start every
        # check_seconds however long this one took.
        time.sleep(max(0.0, args.check_seconds - (_now() - started).total_seconds()))


# Run main() only when the file is started directly, not when imported.
# sys.exit passes main()'s return value to the operating system as the exit code.
if __name__ == "__main__":
    sys.exit(main())

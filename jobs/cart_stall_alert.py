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

Sizes are argued in docs/adr/ADR-007-cart-stall-alert.md from the measured
funnel. Checks are skipped while the freshness alert is firing: a pipeline
that is behind shows missing minutes, and those are a different problem.
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
import time

import psycopg

from freshness_alert import Alert, _now, send

log = logging.getLogger("cart_stall_alert")

# Minutes this young may still be filling: the pipeline needs up to 30 s and a
# file can hold events from the minute before, so wait two full minutes.
SETTLE_MINUTES = 2

_MINUTES = """
SELECT category, minute, cart_adds, purchases
FROM live.scoreboard_minute
WHERE minute >= date_trunc('minute', now()) - make_interval(mins => %(back)s)
  AND minute <  date_trunc('minute', now()) - make_interval(mins => %(settle)s)
ORDER BY category, minute DESC
"""

# Each fire opens a stalled period at the start of the window that fired it;
# the next clear closes it.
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
    periods: dict[str, list] = {}
    with conn.cursor() as cur:
        cur.execute(_STALLS, {"back": back_minutes})
        for cat, action, window_start, at in cur.fetchall():
            p = periods.setdefault(cat, [])
            if action == "fire":
                p.append([window_start, None])
            elif p and p[-1][1] is None:
                p[-1][1] = at
    return periods


def measure(conn, args) -> dict[str, dict]:
    with conn.cursor() as cur:
        cur.execute(_MINUTES, {"back": args.max_window_minutes + args.baseline_minutes + SETTLE_MINUTES,
                               "settle": SETTLE_MINUTES})
        rows = cur.fetchall()
    stalls = stalled_periods(conn, args.max_window_minutes + args.baseline_minutes + SETTLE_MINUTES)
    by_cat: dict[str, list] = {}
    for cat, minute, carts, buys in rows:
        by_cat.setdefault(cat, []).append((minute, carts, buys))
    out = {}
    for cat, mins in by_cat.items():
        # Window: walk back from the newest settled minute until enough cart-adds are seen.
        end = mins[0][0]
        w_carts = w_buys = 0
        start = end
        for minute, carts, buys in mins:
            if (end - minute).total_seconds() / 60 >= args.max_window_minutes:
                break
            w_carts, w_buys, start = w_carts + carts, w_buys + buys, minute
            if w_carts >= args.min_cart_adds:
                break
        def stalled(m):
            return any(a <= m and (b is None or m < b) for a, b in stalls.get(cat, []))

        base = [(c, b) for m, c, b in mins
                if m < start and (start - m).total_seconds() / 60 <= args.baseline_minutes
                and not stalled(m)]
        b_carts, b_buys = sum(c for c, _ in base), sum(b for _, b in base)
        if b_carts >= args.min_baseline_cart_adds:
            normal, normal_src = (100.0 * b_buys / b_carts,
                                  f"last {args.baseline_minutes} min without a stall, {b_carts} cart-adds")
        else:
            normal, normal_src = args.default_per100, "the default: not enough history yet"
        out[cat] = {
            "window_start": start, "window_end": end + dt.timedelta(minutes=1),
            "cart_adds": w_carts, "purchases": w_buys,
            "per100": round(100.0 * w_buys / w_carts, 1) if w_carts else None,
            "normal": round(normal, 1), "normal_src": normal_src,
            "enough": w_carts >= args.min_cart_adds,
        }
    return out


class CartStall(Alert):
    def __init__(self, category: str, args):
        super().__init__(f"cart_stall:{category}", 0.0, args.confirm_checks,
                         args.repeat_minutes * 60, args.clear_after_minutes * 60)
        self.category = category
        self.m: dict = {}

    def _notify(self, args, action, value, since, now, detail):
        m = self.m
        lasted = f"{(now - since).total_seconds() / 60:.0f} min" if since else "n/a"
        window = (f"{m['window_start']:%H:%M}-{m['window_end']:%H:%M} UTC (Accra time)"
                  if m else "n/a")
        if action == "clear":
            subject = f"[Kloud Kart live] RESOLVED {self.category}: shoppers are buying again"
            body = [f"{self.category}: {m['purchases']} purchases per {m['cart_adds']} cart-adds "
                    f"({m['per100']} per 100) in {window}; normal is {m['normal']} per 100.",
                    f"The stall lasted about {lasted}."]
        else:
            head = "STILL " if action == "repeat" else ""
            subject = (f"[Kloud Kart live] {head}CART STALL {self.category}: "
                       f"{m['per100']} purchases per 100 cart-adds (normal {m['normal']})")
            body = [
                f"In {self.category}, shoppers added to cart {m['cart_adds']} times in {window} "
                f"but bought only {m['purchases']} times: {m['per100']} purchases per 100 cart-adds, "
                f"against a normal {m['normal']} ({m['normal_src']}).",
                f"Started: {since:%H:%M} UTC" + (f", {lasted} ago." if action == "repeat" else "."),
                "",
                "Who acts: the sales/marketing lead running the category (Nana's team).",
                "First check, in this order:",
                "  1. Is a promotion live in this category, and is the discount what was advertised?",
                "  2. Can a shopper actually check out? Place a test order for one item in the category.",
                "  3. Are prices or delivery fees for the category showing correctly on the site?",
                "The numbers are current: this mail is held back whenever the live feed is behind.",
            ]
        send(args, subject, "\n".join(body + ["", f"Detail: {detail}"]))


def main() -> int:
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
    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.Formatter.converter = time.gmtime

    conn = psycopg.connect(application_name="kloudkart-cart-stall-alert", autocommit=True)
    alerts: dict[str, CartStall] = {}
    log.info("checking every %.0f s; fire below %.0f%% of normal, clear at %.0f%%; mail to %s",
             args.check_seconds, args.fire_ratio * 100, args.clear_ratio * 100, args.mail_to)
    while True:
        started = _now()
        with conn.cursor() as cur:
            cur.execute("SELECT alert_name, firing FROM live.alert_state")
            state = dict(cur.fetchall())
        if state.get("freshness"):
            log.info("freshness alert is firing; cart-stall checks paused")
        else:
            for cat, m in sorted(measure(conn, args).items()):
                a = alerts.setdefault(cat, CartStall(cat, args))
                a.m = m
                if not m["enough"]:
                    continue
                firing = state.get(a.name, False)
                # Hysteresis: a firing alert stays bad until conversion is back to 80 % of normal.
                limit = m["normal"] * (args.clear_ratio if firing else args.fire_ratio)
                over = m["per100"] < limit
                detail = (f"window {m['window_start']:%H:%M}-{m['window_end']:%H:%M} "
                          f"cart_adds={m['cart_adds']} purchases={m['purchases']} per100={m['per100']} "
                          f"normal={m['normal']} limit={limit:.1f}")
                a.step(conn, args, m["per100"], detail, over=over, window_start=m["window_start"])
                log.info("%s %s", cat, detail)
        time.sleep(max(0.0, args.check_seconds - (_now() - started).total_seconds()))


if __name__ == "__main__":
    sys.exit(main())

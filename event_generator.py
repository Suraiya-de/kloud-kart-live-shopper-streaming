#!/usr/bin/env python3
"""
event_generator.py — Kloud Kart's shopper-event feed simulator.

This is the web team's simulator. In production, the storefront writes CSV
micro-batches of shopper events into a folder every few seconds; this reproduces
that, including the ways it misbehaves.

Run as shipped. You will be told which cohort to run under.

--------------------------------------------------------------------------------
USAGE
--------------------------------------------------------------------------------
    # a normal run: writes a file every ~3 seconds for 20 minutes
    python event_generator.py --cohort <your-cohort> --out ./landing

    # a shorter run while you are developing
    python event_generator.py --cohort <your-cohort> --out ./landing --minutes 3

    # flash sale: traffic doubles for a two-hour window, compressed
    python event_generator.py --cohort <your-cohort> --out ./landing --flash-sale

    # the incident from last month: re-upload an afternoon's files
    python event_generator.py --replay ./landing --out ./landing

    # emit as fast as possible, for load work (no sleeping between batches)
    python event_generator.py --cohort <your-cohort> --out ./landing --no-wait

    # load test at a target rate: about N events per second, for --minutes
    python event_generator.py --cohort <your-cohort> --out ./landing --rate 2000

    # publish to a Kafka-API topic (e.g. the Redpanda service), not a folder
    #   pip install kafka-python==3.0.11     (only needed for --sink kafka)
    python event_generator.py --cohort <your-cohort> --sink kafka \
        --bootstrap localhost:19092 --topic shopper-events

    # the re-upload incident, but onto the topic
    python event_generator.py --replay ./landing --sink kafka \
        --bootstrap localhost:19092 --topic shopper-events

Stop it with Ctrl-C. It is safe to run again into the same folder; sequence
numbers continue from what is already there.

--------------------------------------------------------------------------------
WHAT IT WRITES
--------------------------------------------------------------------------------
One CSV per micro-batch, named:

    events_<seq:06d>_<wallclock:%Y%m%dT%H%M%S>.csv

Header, when present:

    event_id,event_time,session_id,customer_id,product_id,category,
    event_type,quantity,unit_price,currency,device,city

Each batch holds roughly 40-120 rows.

With --sink kafka, nothing is written to the folder. Each row of a batch
becomes one message on the topic:

    key     : the session_id (no key when it is blank)
    value   : the row as one CSV line, UTF-8, no line ending, columns in
              the header order above (a batch may carry extra columns)
    headers : batch_file = the file name the batch would have had

No header line is published. The feed itself is generated exactly as in
folder mode: same cohort, same events.

--------------------------------------------------------------------------------
WHERE IT FITS IN THE PIPELINE
--------------------------------------------------------------------------------
This is the START of the pipeline. It plays the storefront. Everything else
(the Spark streaming job, PostgreSQL, the alerts, reconcile.py) reads what this
script produces:

    event_generator.py  ->  landing folder of CSV files  ->  Spark job  ->  PostgreSQL

The feed is random, but the randomness is seeded. A "seed" is the starting
number of a random-number generator. Same seed, same "random" numbers, so the
same cohort name always gives the same events and the same problems. That is
what lets the reconcile step check the database against the files afterwards.

--------------------------------------------------------------------------------
THE DELIBERATE DATA PROBLEMS (why the output is messy on purpose)
--------------------------------------------------------------------------------
Real feeds are dirty. The lab asks you to build a pipeline that survives that,
so this script injects problems at fixed rates. The percentages below are the
chance per row (or per file) in the code. Where they live: _event(), write_batch().

  Per row (_event):
    * Event-type spellings: "view", "View", "PAGE_VIEW", "cart_add", "AddToCart",
      "checkout" and so on. They all mean one of three things (view, add to
      cart, purchase). The pipeline must map them to one clean name.
    * Four date formats: 80% plain "2026-03-01 14:05:09", 13% ISO with a
      "+00:00" offset, 5.5% epoch milliseconds (a big number), 1.5% day/month/
      year with minutes only ("01/03/2026 14:05", no seconds).
    * Late events: 3% are 2-24 minutes old, 0.4% are 2-30 hours old. They arrive
      after the live scoreboard has moved on.
    * Prices in pesewas (1.1%): 100 pesewas = 1 cedi, so 240.00 cedis becomes
      "24000" with the currency "GHp". Needs dividing by 100.
    * Unreadable prices (0.6%): blank, "N/A", "null", "GHS 240.00", "1,240.00".
    * Bad quantity (0.5%): 0, -1 or -2. You cannot buy zero or minus one item.
    * Missing product id (0.4%) and unknown product id 50000-59999 (0.3%).
    * Missing session id (0.4%).
    * Category written the wrong way (0.5%): "fashion", "Groceries " (trailing
      space), "phones & accessories", and so on.
    * Unreadable event time (0.3%): "", "not_a_date", "2026-13-45 99:99:99".
    * City with a region tacked on (0.2%): "Accra, Greater Accra".
    * Guest shoppers: about 42% of sessions have no customer_id. This is normal.

  Per batch (write_batch):
    * Exact duplicates (22% of batches): 1-4 rows are copied word for word.
    * Re-sent old ids (14% of batches, once enough ids exist): an id from an
      earlier batch is reused on a different event. Same id, different content:
      a "conflict". The pipeline keeps the first copy it saw.
    * Missing header line (2% of files) and an extra "ab_variant" column
      (1.5% of files).
    * Truncated lines (0.25% of rows): the line is cut short part-way.
    * Non-atomic arrival (2% of files): the file is copied into place, not
      renamed, so a reader could briefly see a half-written file.

  Whole-file (replay): re-uploading an afternoon's files under new names, as
  happened last month. See replay().

"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import random
import shutil
import signal
import sys
import time
from pathlib import Path

# The column names, in the order they are written to every CSV file.
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]

# A dictionary (dict): category name -> list of product names in that category.
CATEGORIES = {
    "Phones and Accessories": ["Tecno Spark 20", "Infinix Hot 40", "Oraimo Power Bank",
                               "Samsung A15", "Silicone Case", "USB-C Fast Charger",
                               "Screen Protector", "itel A60"],
    "Appliances": ["Nasco Blender", "Midea Fan 16in", "Binatone Kettle",
                   "Hisense Chest Freezer", "Bruhm Microwave", "LG Washing Machine"],
    "Fashion": ["Ankara Dress", "Leather Sandals", "Denim Jacket", "Kente Stole",
                "Canvas Sneakers", "Cotton Shirt"],
    "Groceries": ["Frytol Oil 5L", "Perfumed Rice 25kg", "Voltic Water 750ml",
                  "Fanmilk Yoghurt", "Milo 800g", "Gino Tomato Paste"],
}
# Price range in Ghana cedis (GHS) for each category: (cheapest, dearest).
PRICES = {
    "Phones and Accessories": (18, 3200), "Appliances": (120, 6500),
    "Fashion": (25, 480), "Groceries": (4, 320),
}
# Lists with repeats are a cheap way to weight a random choice: "android" appears
# three times out of six, so it is picked about half of the time. Same idea for CITIES.
DEVICES = ["android", "android", "android", "ios", "desktop", "mobile_web"]
CITIES = ["Accra", "Accra", "Kumasi", "Tema", "Takoradi", "Tamale", "Cape Coast",
          "Ho", "Sunyani", "Lagos"]

# Messy ways the storefront spells each event type. Each list is sampled at random,
# so "view" is common and "PAGE_VIEW" is rare. The pipeline has to treat them all alike.
VIEW_SPELLINGS  = ["view", "view", "view", "View", "PAGE_VIEW", "product_view"]
CART_SPELLINGS  = ["add_to_cart", "add_to_cart", "add_to_cart", "cart_add", "AddToCart"]
BUY_SPELLINGS   = ["purchase", "purchase", "purchase", "Purchase", "PURCHASE", "checkout"]

# A flag the main loop checks. Ctrl-C flips it to False so we stop politely.
RUNNING = True


def stop(_sig, _frm):
    """Ctrl-C handler: ask the main loop to finish the current batch and stop.

    Why it exists: stopping mid-write could leave a half-written file.
    In: the signal number and stack frame, which Python passes in and we ignore
    (names start with "_" to say "unused").
    Out: nothing. Side effects: sets the global RUNNING to False and prints a
    notice to stderr (the error channel, so it does not mix with normal output).
    """
    # "global" lets this function change the module-level RUNNING, not a local copy.
    global RUNNING
    RUNNING = False
    print("\nstopping after this batch...", file=sys.stderr)


# ------------------------------------------------------------------ the feed
class Feed:
    """Builds fake shopper events and writes them out one batch (file) at a time.

    A class bundles data (the random generator, the open shopping sessions, the
    file counter) with the functions that use it. "self" means "this Feed".
    Create one Feed per run, then call write_batch() repeatedly.
    """

    def __init__(self, cohort: str, out: Path, flash: bool, sink=None):
        """Set up the feed: the random generator, product catalogue and counters.

        In: cohort (text, e.g. "team-a", the seed), out (folder to write into),
        flash (True doubles the traffic), sink (None = write files, or a
        KafkaSink = publish to a topic).
        Out: nothing (a constructor). Side effects: looks at the files already
        in `out` so numbering continues.
        """
        # The cohort name is the only seed. Same cohort, same defects.
        self.rnd = random.Random(f"kloudkart::{cohort}")
        self.cohort = cohort
        self.out = out
        self.flash = flash
        self.sink = sink            # None = write files to the folder
        self.products = self._build_catalogue()
        # Open shopper sessions: session id -> what that shopper is doing now.
        self.sessions: dict[str, dict] = {}
        # Every event id issued so far, so we can later re-send an old one on purpose.
        self.emitted_ids: list[str] = []
        self.seq = self._next_seq()
        self.n_rows = 0           # running total of rows written
        # One note per file written (name, row count, header?, extra column?),
        # used for the optional truth manifest and for the "rows" printout.
        self.truth: list[dict] = []

    def _build_catalogue(self):
        """Make the product list: one entry per product with a fixed price.

        Why: the same product must keep the same price all run, so the
        reconcile and price checks have something to compare against.
        In: nothing (uses CATEGORIES and PRICES). Out: a list of dicts like
        {"product_id": 9001, "name": "Tecno Spark 20", "category": ..., "price": 1234.5}.
        Product ids start at 9001. Prices are drawn at random inside the
        category range, rounded to 2 decimal places.
        """
        cat = []
        pid = 9000
        for category, names in CATEGORIES.items():
            lo, hi = PRICES[category]
            for name in names:
                pid += 1
                cat.append({"product_id": pid, "name": name, "category": category,
                            "price": round(self.rnd.uniform(lo, hi), 2)})
        return cat

    def _next_seq(self) -> int:
        """Work out the next file sequence number from files already in the folder.

        Why: running the generator again into the same folder must carry on
        numbering, not start again at 1 and overwrite.
        In: nothing (reads self.out). Out: a whole number.
        A file called events_000042_20260301T140509.csv has sequence number 42:
        split("_")[1] takes the text between the first and second underscore.
        """
        existing = sorted(self.out.glob("events_*.csv"))
        if not existing:
            return 1
        # try/except: if a file name has an unexpected shape, int() or [1] fails
        # with ValueError/IndexError. We then fall back to counting the files.
        # The max(...) is a generator expression: a compact loop that yields one
        # number per file.
        try:
            return max(int(p.name.split("_")[1]) for p in existing) + 1
        except (IndexError, ValueError):
            return len(existing) + 1

    # ------------------------------------------------------------- one event
    def _event(self, now: dt.datetime) -> list:
        """Make ONE event row (a list of 12 values, in HEADER order), flaws included.

        Why: this is where the shopper behaviour and most data problems live.
        In: now, the current UTC time, used to give the event a timestamp.
        Out: a list: [event_id, event_time, session_id, customer_id, product_id,
        category, event_type, quantity, unit_price, currency, device, city].
        Side effects: advances the random stream, updates self.sessions and
        records the new id in self.emitted_ids.
        Each "if r.random() < 0.011" below reads as "an 1.1% chance of ...".
        """
        r = self.rnd
        # a session either continues or a new shopper arrives
        if self.sessions and r.random() < 0.62:
            sid = r.choice(list(self.sessions))
            s = self.sessions[sid]
        else:
            sid = f"s-{r.getrandbits(40):010x}"
            s = {"customer_id": (f"c-{r.randint(100000, 199999)}"
                                 if r.random() < 0.58 else ""),
                 "product": r.choice(self.products),
                 "stage": 0,
                 "device": r.choice(DEVICES),
                 "city": r.choice(CITIES)}
            self.sessions[sid] = s
            if len(self.sessions) > 900:
                for k in list(self.sessions)[:300]:
                    del self.sessions[k]

        # funnel: view -> add_to_cart -> purchase, with realistic drop-off
        # "stage" remembers how far this shopper has got: 0 browsing, 1 about to
        # add to basket, 2 about to buy, 3 finished (then they browse again).
        if s["stage"] == 0:
            kind = "view"
            if r.random() < 0.26:
                s["stage"] = 1
        elif s["stage"] == 1:
            kind = "add_to_cart"
            s["stage"] = 2 if r.random() < 0.42 else 3
        elif s["stage"] == 2:
            kind = "purchase"
            s["stage"] = 3
        else:
            kind = "view"
            s["product"] = r.choice(self.products)

        # Pick a messy spelling of the clean event type (see the spelling lists above).
        spellings = {"view": VIEW_SPELLINGS, "add_to_cart": CART_SPELLINGS,
                     "purchase": BUY_SPELLINGS}[kind]
        etype = r.choice(spellings)

        prod = s["product"]
        # r.choices picks with weights: 1 item 74% of the time, 2 items 17%, and so on.
        qty = 1 if kind == "view" else r.choices([1, 2, 3, 5], weights=[74, 17, 7, 2])[0]
        price = prod["price"]
        currency = "GHS"

        # event time: normally 0-25 seconds before "now"
        ts = now - dt.timedelta(seconds=r.randint(0, 25))
        if r.random() < 0.030:                       # late by minutes
            ts = now - dt.timedelta(minutes=r.randint(2, 24))
        if r.random() < 0.004:                       # very late
            ts = now - dt.timedelta(hours=r.randint(2, 30))

        # Choose how to WRITE the time. One random number picks a band:
        # below 0.80 -> plain text, 0.80-0.93 -> ISO with offset, and so on.
        fmt = r.random()
        if fmt < 0.80:
            t = ts.strftime("%Y-%m-%d %H:%M:%S")
        elif fmt < 0.93:
            t = ts.strftime("%Y-%m-%dT%H:%M:%S+00:00")
        elif fmt < 0.985:
            t = str(int(ts.timestamp() * 1000))      # epoch millis
        else:
            t = ts.strftime("%d/%m/%Y %H:%M")        # the reporting export format

        # A unique event id: "e-" plus 13 hex digits (the :013x f-string format means
        # "write this number in base 16, padded with zeros to 13 characters").
        eid = f"e-{r.getrandbits(52):013x}"
        self.emitted_ids.append(eid)
        # Keep the memory bounded: once the list is long, forget the oldest 20,000.
        if len(self.emitted_ids) > 60000:
            del self.emitted_ids[:20000]

        # Build the clean row first. Positions: 0 id, 1 time, 2 session, 3 customer,
        # 4 product, 5 category, 6 type, 7 quantity, 8 price, 9 currency, 10 device, 11 city.
        # The blocks below then damage single fields, each with a small probability.
        row = [eid, t, sid, s["customer_id"], prod["product_id"], prod["category"],
               etype, qty, f"{price:.2f}", currency, s["device"], s["city"]]

        if r.random() < 0.011:      # price in pesewas: 100 x the price, currency "GHp"
            row[8] = f"{price * 100:.0f}"
            row[9] = "GHp"
        if r.random() < 0.006:      # price that is not a plain number
            row[8] = r.choice(["", "N/A", "null", "GHS 240.00", "1,240.00"])
        if r.random() < 0.005:      # impossible quantity
            row[7] = r.choice([0, -1, -2])
        if r.random() < 0.004:      # product id missing
            row[4] = ""
        if r.random() < 0.003:      # product id that is not in the catalogue
            row[4] = r.randint(50000, 59999)
        if r.random() < 0.004:      # session id missing
            row[2] = ""
        if r.random() < 0.005:      # category spelt or cased differently
            row[5] = r.choice(["phones & accessories", "PHONES AND ACCESSORIES",
                               "Phones and accessories", "Groceries ", "fashion"])
        if r.random() < 0.003:      # event time that cannot be read as a date
            row[1] = r.choice(["", "0000-00-00 00:00:00", "not_a_date",
                               "2026-13-45 99:99:99"])
        if r.random() < 0.002:      # city with a region attached
            row[11] = f"{row[11]}, Greater Accra"
        return row

    # -------------------------------------------------------------- one batch
    def write_batch(self) -> Path:
        """Make one micro-batch (about 40-120 rows) and deliver it as a CSV file.

        Why: this is one "tick" of the storefront. It also injects the
        batch-level problems (duplicates, re-sent ids, header and column quirks,
        truncated lines, non-atomic arrival).
        In: nothing. Out: the Path of the file written (or just the file name when
        publishing to Kafka). Side effects: writes a file into self.out (or
        sends messages), updates self.n_rows and self.truth.
        """
        r = self.rnd
        now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
        n = r.randint(40, 120)           # rows in this batch
        if self.flash:
            n = int(n * r.uniform(1.8, 2.4))

        # List comprehension: build a list by running _event n times.
        # "_" is the loop variable we do not need.
        rows = [self._event(now) for _ in range(n)]

        # PROBLEM: exact duplicates. Copy 1-4 existing rows unchanged, so the same
        # event id appears twice with identical content (a double send).
        # list(...) makes a copy so later edits do not change the original.
        if r.random() < 0.22 and rows:
            for _ in range(r.randint(1, 4)):
                rows.append(list(r.choice(rows)))

        # PROBLEM: re-sent old ids. Take a current row, but give it the id of an
        # EARLIER event (not one of the last 200). Same id, different content:
        # a conflict. The pipeline should keep the first version it saw.
        if r.random() < 0.14 and len(self.emitted_ids) > 500:
            for _ in range(r.randint(1, 3)):
                old = list(r.choice(rows))
                old[0] = r.choice(self.emitted_ids[:-200])
                rows.append(old)

        # Mix the order so duplicates are not sitting next to the originals.
        r.shuffle(rows)

        # PROBLEMS: 2% of files lose their header line; 1.5% gain an extra column.
        write_header = True
        extra_column = False
        if r.random() < 0.020:
            write_header = False
        if r.random() < 0.015:
            extra_column = True

        # The sequence number goes up BEFORE the file is named, so on a fresh folder
        # the first file is events_000002_... The :06d pads it to six digits.
        self.seq += 1
        name = (f"events_{self.seq:06d}_"
                f"{dt.datetime.now().strftime('%Y%m%dT%H%M%S')}.csv")
        if self.sink is not None:
            return self._publish_batch(name, rows, write_header, extra_column)

        # Write to a hidden temporary name first (leading dot + ".partial"), so the
        # Spark job, which ignores hidden files, never reads a half-written file.
        tmp = self.out / f".{name}.partial"
        final = self.out / name

        # "with" opens the file and guarantees it is closed at the end of the block,
        # even if an error happens. csv.writer takes care of commas and quotes.
        with tmp.open("w", newline="") as fh:
            w = csv.writer(fh)
            if write_header:
                w.writerow(HEADER + (["ab_variant"] if extra_column else []))
            for row in rows:
                out_row = list(row)
                if extra_column:
                    out_row.append(r.choice(["A", "B", ""]))
                # PROBLEM: truncated line (0.25% of rows). Keep only the first
                # 4..(n-1) fields, as if the line was cut off part-way. [: k] is
                # a slice meaning "the first k items".
                if r.random() < 0.0025:
                    out_row = out_row[: r.randint(4, len(out_row) - 1)]
                w.writerow(out_row)

        # PROBLEM: non-atomic arrival (2% of files). Renaming is instant, so the
        # file appears complete. Copying takes time, so a reader may catch the file
        # half-copied. This tests that the job does not trust a file too early.
        if r.random() < 0.02:
            shutil.copyfile(tmp, final)
            tmp.unlink()
        else:
            tmp.rename(final)

        self.n_rows += len(rows)
        self.truth.append({"file": name, "rows": len(rows),
                           "header": write_header, "extra_column": extra_column})
        return final

    def _publish_batch(self, name, rows, write_header, extra_column) -> Path:
        """--sink kafka: the same batch, one message per row. It draws from the
        random stream exactly as the folder writer does, so the feed is the
        same whichever sink you choose.

        In: name (the file name the batch would have had), rows (the list of rows),
        write_header and extra_column (the choices already made in write_batch).
        Out: Path(name), only a name, no real file. Side effects: sends one
        Kafka message per row and waits for them to be delivered (flush).
        """
        r = self.rnd
        for row in rows:
            out_row = list(row)
            if extra_column:
                out_row.append(r.choice(["A", "B", ""]))
            if r.random() < 0.0025:
                out_row = out_row[: r.randint(4, len(out_row) - 1)]
            self.sink.send(key=str(row[2]), line=_csv_line(out_row),
                           batch_file=name)
        r.random()                  # the folder writer's rename draw
        self.sink.flush()
        self.n_rows += len(rows)
        self.truth.append({"file": name, "rows": len(rows),
                           "header": write_header, "extra_column": extra_column})
        return Path(name)


def _csv_line(fields) -> str:
    """Turn a list of values into one CSV text line, with no line ending.

    Why: Kafka messages carry a single line of CSV text per row.
    In: e.g. ["e-1", "2026-03-01 14:05:09", "s-9"]. Out: 'e-1,2026-03-01 14:05:09,s-9'.
    io.StringIO is an in-memory "file", so csv.writer can write to it.
    """
    buf = io.StringIO()
    csv.writer(buf).writerow(fields)
    return buf.getvalue().rstrip("\r\n")


# -------------------------------------------------------------- kafka sink
class KafkaSink:
    """Publishes rows to a Kafka-API topic. kafka-python is imported here, not
    at the top, so folder mode needs nothing beyond the standard library.

    Kafka is a message queue: programs publish messages to a named "topic" and
    others read them. Only used when you pass --sink kafka.
    """

    def __init__(self, bootstrap: str, topic: str):
        """Connect to Kafka.

        In: bootstrap (server address, e.g. "localhost:19092"; several can be
        separated by commas), topic (the queue name). Out: nothing.
        Side effects: opens a network connection. Stops the program with a
        helpful message if kafka-python is not installed.
        """
        try:
            from kafka import KafkaProducer
        except ImportError:
            sys.exit("--sink kafka needs the kafka-python package:\n"
                     "    pip install kafka-python==3.0.11")
        self.topic = topic
        # acks="all": wait until Kafka confirms the message is safely stored.
        # linger_ms=20: wait up to 20 ms to group messages into one network send.
        self.producer = KafkaProducer(bootstrap_servers=bootstrap.split(","),
                                      acks="all", linger_ms=20)
        self.sent = 0

    def send(self, key: str, line: str, batch_file: str):
        """Queue one message on the topic.

        In: key (the session id, used by Kafka to keep one shopper's events in
        order; empty means no key), line (the CSV text of one row), batch_file
        (name of the batch, stored in a header on the message).
        Out: nothing. Side effect: the message is buffered; flush() delivers it.
        """
        self.producer.send(self.topic,
                           key=key.encode("utf-8") if key else None,
                           value=line.encode("utf-8"),
                           headers=[("batch_file", batch_file.encode("utf-8"))])
        self.sent += 1

    def flush(self):
        """Wait until every queued message has been delivered to Kafka."""
        self.producer.flush()

    def close(self):
        """Deliver anything still queued, then close the connection."""
        self.producer.flush()
        self.producer.close()


# ------------------------------------------------------------------- replay
def replay(src: Path, out: Path, sink=None) -> int:
    """Re-upload an afternoon's files, exactly as happened in production during
    last month's outage. Same content, new filenames, new arrival times.

    Why: the pipeline must not count the same events twice when a file is
    re-sent. This recreates that incident so you can prove it copes.
    In: src (folder holding files that already landed), out (folder to write the
    copies into), sink (None = copy files, or a KafkaSink = publish the rows).
    Out: how many files were re-sent (0 means nothing was found).
    Side effects: writes files or sends messages, prints one line per file and
    pauses 0.4 s between files so they arrive at different times.
    """
    files = sorted(src.glob("events_*.csv"))
    if not files:
        print(f"no events_*.csv in {src}", file=sys.stderr)
        return 0
    # The "window" is the LAST half of the files, but at least 4 (and never more
    # than exist). files[-k:] is a slice meaning "the last k items".
    window = files[-min(len(files), max(4, len(files) // 2)):]
    # Highest sequence number so far; the copies get numbers above it.
    base = max(int(f.name.split("_")[1]) for f in files)
    print(f"re-uploading {len(window)} file(s) that already landed once")
    if sink is not None:
        for f in window:
            lines = f.read_text(encoding="utf-8").splitlines()
            # Drop the header line: Kafka messages carry data rows only.
            if lines and lines[0].startswith("event_id,"):
                lines = lines[1:]
            for line in lines:
                # csv.reader expects a list of lines; next(..., []) takes its first
                # result, or an empty list if the line is empty.
                fields = next(csv.reader([line]), [])
                sink.send(key=fields[2] if len(fields) > 2 else "",
                          line=line, batch_file=f.name)
            sink.flush()
            print(f"  {f.name}  ->  topic {sink.topic} ({len(lines)} messages)")
            time.sleep(0.4)
        return len(window)
    # enumerate(window, 1) gives pairs (1, first file), (2, second file), ...
    for i, f in enumerate(window, 1):
        name = (f"events_{base + i:06d}_"
                f"{dt.datetime.now().strftime('%Y%m%dT%H%M%S')}.csv")
        # Copy under a hidden name, then rename, so the job never sees a half copy.
        tmp = out / f".{name}.partial"
        shutil.copyfile(f, tmp)
        tmp.rename(out / name)
        print(f"  {f.name}  ->  {name}")
        time.sleep(0.4)
    return len(window)


# --------------------------------------------------------------------- main
def main() -> int:
    """Read the command-line options, then run the feed (or the replay).

    In: nothing directly; it reads sys.argv through argparse. argparse is
    Python's standard command-line reader: each ap.add_argument(...) declares an
    option such as --minutes 3 with a type and default, and also builds --help.
    Out: the exit code, 0 for success and 1 for "nothing to replay"
    (sys.exit(main()) at the bottom hands it to the shell).
    Side effects: writes files or Kafka messages, prints progress, and can write a
    "truth" JSON file when --emit-truth is given.
    """
    ap = argparse.ArgumentParser(
        description="Kloud Kart shopper-event feed simulator.",
        epilog="Run as shipped. Your cohort name is the seed: same cohort, same feed.")
    ap.add_argument("--cohort", help="your cohort name, as given to you. Seeds the feed.")
    ap.add_argument("--out", type=Path, default=Path("./landing"),
                    help="folder to drop micro-batches into (default ./landing)")
    ap.add_argument("--minutes", type=float, default=20.0,
                    help="how long to run (default 20)")
    ap.add_argument("--interval", type=float, default=3.0,
                    help="seconds between batches (default 3)")
    ap.add_argument("--flash-sale", action="store_true",
                    help="roughly double the traffic, as a promotion does")
    ap.add_argument("--no-wait", action="store_true",
                    help="do not sleep between batches; for load work. This "
                         "produces a very large number of rows very quickly -- "
                         "pair it with --max-batches")
    ap.add_argument("--max-batches", type=int, default=0,
                    help="stop after this many files (0 = no limit)")
    ap.add_argument("--rate", type=float, default=0,
                    help="target events per second, for load tests. Paces "
                         "batches to hit it and replaces --interval "
                         "(default 0 = off)")
    ap.add_argument("--sink", choices=["folder", "kafka"], default="folder",
                    help="where batches go: files in --out (default) or "
                         "messages on a Kafka-API topic")
    ap.add_argument("--bootstrap", default="localhost:19092",
                    help="Kafka bootstrap servers, for --sink kafka "
                         "(default localhost:19092)")
    ap.add_argument("--topic", default="shopper-events",
                    help="topic, for --sink kafka (default shopper-events)")
    ap.add_argument("--replay", type=Path,
                    help="re-upload files that already landed once, from this folder")
    ap.add_argument("--emit-truth", type=Path,
                    help=argparse.SUPPRESS)      # instructor use
    args = ap.parse_args()

    # ap.error prints the problem and exits with a usage message.
    if args.rate < 0:
        ap.error("--rate must be positive")
    if args.rate and args.no_wait:
        ap.error("use --rate or --no-wait, not both")

    sink = None
    if args.sink == "kafka":
        sink = KafkaSink(args.bootstrap, args.topic)
    else:
        args.out.mkdir(parents=True, exist_ok=True)

    if args.replay:
        n = replay(args.replay, args.out, sink)
        if sink is not None:
            sink.close()
        return 0 if n else 1

    if not args.cohort:
        ap.error("--cohort is required (or use --replay). Ask your instructor "
                 "which cohort to run under.")

    # From now on Ctrl-C calls stop() instead of killing the program straight away.
    signal.signal(signal.SIGINT, stop)
    feed = Feed(args.cohort, args.out, args.flash_sale, sink)
    deadline = time.time() + args.minutes * 60

    print(f"cohort   : {args.cohort}")
    if sink is None:
        print(f"landing  : {args.out.resolve()}")
    else:
        print(f"topic    : {args.topic} on {args.bootstrap}")
    if args.rate:
        print(f"duration : {args.minutes:g} min, paced to ~{args.rate:g} "
              "events/s" + ("  [FLASH SALE]" if args.flash_sale else ""))
    else:
        print(f"duration : {args.minutes:g} min, a batch every {args.interval:g}s"
              + ("  [FLASH SALE]" if args.flash_sale else ""))
    print("Ctrl-C to stop.\n")

    if args.no_wait and not args.max_batches:
        print("warning: --no-wait with no --max-batches will write hundreds of\n"
              "         thousands of rows a minute. Ctrl-C when you have enough.\n",
              file=sys.stderr)

    # Main loop: write a batch, then wait, until time is up or Ctrl-C is pressed.
    batches = 0
    started = time.time()
    while RUNNING and time.time() < deadline:
        f = feed.write_batch()
        batches += 1
        if not args.rate:
            print(f"  {f.name}  ({feed.truth[-1]['rows']} rows)")
        if args.max_batches and batches >= args.max_batches:
            break
        if args.rate:
            # sleep until the running average is back on the target rate
            ahead = feed.n_rows / args.rate - (time.time() - started)
            if ahead > 0:
                time.sleep(ahead)
            if batches % 50 == 0:
                so_far = feed.n_rows / max(time.time() - started, 1e-9)
                print(f"  {batches} batches, {feed.n_rows} rows, "
                      f"{so_far:,.0f} events/s so far")
        else:
            time.sleep(0.02 if args.no_wait else args.interval)

    if sink is not None:
        sink.close()
    if args.rate:
        elapsed = max(time.time() - started, 1e-9)
        print(f"\nachieved {feed.n_rows / elapsed:,.0f} events/s against a "
              f"target of {args.rate:g}, over {elapsed:,.1f}s. Well short of "
              "the target means the generator itself is the bottleneck.")

    print(f"\n{batches} file(s), {feed.n_rows} row(s) written.")
    print("Row counts are per file as written. What reaches your tables is your "
          "problem to account for.")

    # Optional: save a summary of what was written (used by the instructor).
    if args.emit_truth:
        args.emit_truth.write_text(json.dumps(
            {"cohort": args.cohort, "batches": batches, "rows": feed.n_rows,
             "files": feed.truth}, indent=2))
        print(f"truth manifest -> {args.emit_truth}")
    return 0


# Runs main() only when the file is run directly (python event_generator.py ...),
# not when another file imports it.
if __name__ == "__main__":
    sys.exit(main())

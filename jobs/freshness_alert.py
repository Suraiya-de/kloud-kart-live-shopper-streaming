"""Freshness alert: mails on-call when files stay unqueryable for more than 30 s.

Runs beside the streaming job, not inside it, so a dead or stuck job cannot
silence its own alarm. Every check measures the worst landed-to-queryable time
of two kinds of file: files on disk that no batch has committed yet (their age
so far), and files committed since the previous check (their final latency).
Rules (defended in ADR-005 and runbook.md):

  fire    worst > 30 s on 2 consecutive checks (one slow batch is not paged)
  repeat  every 15 min while still firing, never more often
  clear   worst <= 30 s for 60 s without a break, then one "resolved" mail

A second alert, feed_silent, fires when no file has landed for 2 minutes:
the pipeline is healthy but the numbers have stopped moving all the same.
State lives in live.alert_state, so restarting this checker never re-pages.

Where it sits: this is a long-running watchdog process, started by the
launcher scripts (kk.ps1 / run_all.ps1) in its own container. It reads two
things: the landing folder (files that have arrived) and PostgreSQL tables
live.ingested_files and live.batches (files the streaming job has committed).
It writes to live.alert_state and live.alert_log, and sends mail through an
SMTP server (Mailpit in the demo).

Who calls it: nobody imports it as a program, but cart_stall_alert.py imports
three things from here: the Alert class (the state machine), _now() and send().
So the state machine below is shared by every alert in the project.

The state machine in one picture. An alert is either quiet or firing.

    quiet  --(bad on N checks in a row)-->  FIRING    sends "fire" mail
    FIRING --(still bad, and long enough since last mail)--> sends "repeat"
    FIRING --(good for clear_after_s without a break)-->  quiet, sends "clear"

A "check" is one pass of the loop in main(). "Bad" means the measured value is
over its limit. feed_silent is simply a second Alert with a different measure
(seconds since the newest file landed) and N = 1.
"""
# This line lets type hints like `float | None` ("a number or nothing") work
# on older Python versions. It has no effect on behaviour.
from __future__ import annotations

# argparse reads command-line options; datetime handles dates and times;
# logging prints timestamped messages; os talks to the file system;
# smtplib sends mail; sys and time give exit codes, clocks and sleep.
import argparse
import datetime as dt
import logging
import os
import smtplib
import sys
import time
from email.message import EmailMessage

# psycopg is the library that talks to PostgreSQL from Python.
import psycopg

# A named logger: every message it prints is labelled "freshness_alert".
log = logging.getLogger("freshness_alert")
# UTC is the world reference time zone. All times here are in UTC so that
# comparisons never depend on the machine's local clock settings.
UTC = dt.timezone.utc

# Text pointing the on-call person to the written instructions; used in mails.
RUNBOOK = "runbook.md, section 'The freshness alert fired'"


def _now() -> dt.datetime:
    """Return the current date and time in UTC.

    Why it exists: one place to get "now", always with the UTC zone attached,
    so every subtraction of times in this file and in cart_stall_alert.py is
    safe. Takes no input. No side effects.
    Example output: datetime(2026, 12, 20, 14, 3, 5, tzinfo=UTC).
    """
    return dt.datetime.now(UTC)


def measure(conn, landing: str, since: dt.datetime) -> dict:
    """Take one reading of how far the live numbers are behind the feed.

    Why it exists: the alert needs a single "worst delay" number per check.
    Two kinds of file count towards it:
      1. files in the landing folder that the job has NOT committed yet. Their
         delay so far is their age (now minus the time they landed);
      2. files the job committed since the previous check. Their delay is final:
         commit time minus landing time.
    The worst (largest) of all those delays is what gets compared to the limit.

    Inputs:
        conn: an open PostgreSQL connection.
        landing: path of the landing folder, for example "spark_landing/live".
        since: time of the previous check; only commits after it are counted.

    Output: a dictionary (name -> value pairs) with these keys:
        worst_s: the worst delay in seconds, for example 12.4.
        waiting_files: how many files are on disk but not yet committed.
        oldest_waiting / oldest_waiting_age_s: name and age of the oldest one.
        committed_since_last_check: number of files committed since `since`.
        worst_committed_s: largest final delay among those files.
        last_commit_at: time of the most recent batch commit (or None).
        feed_silent_s: seconds since the newest file landed (None if no files).

    Side effects: reads the database and the folder only. Changes nothing.
    """
    # `with` opens the cursor (the object that runs SQL) and closes it for us.
    with conn.cursor() as cur:
        # SQL: get the name of every file the job has already committed.
        cur.execute("SELECT file_name FROM live.ingested_files")
        # {r[0] for r in ...} is a set comprehension: a set of the first
        # column of every row. A set gives quick "is it in there?" tests.
        done = {r[0] for r in cur.fetchall()}
        # SQL: among files committed after `since`, find the largest gap
        # between landing and commit (EXTRACT(EPOCH ...) turns a time gap
        # into seconds) and how many such files there are. %s is a
        # placeholder filled safely from the tuple (since,).
        cur.execute("""
            SELECT MAX(EXTRACT(EPOCH FROM committed_at - landed_at)), COUNT(*)
            FROM live.ingested_files WHERE committed_at > %s""", (since,))
        # Tuple unpacking: the single result row has two values; each goes
        # into its own variable.
        recent_max, recent_n = cur.fetchone()
        # SQL: the time of the most recent batch commit, for the mail detail.
        cur.execute("SELECT MAX(committed_at) FROM live.batches")
        last_commit = cur.fetchone()[0]
    now = _now()
    # Starting values: no oldest file yet, no files waiting, none seen landing.
    oldest_name, oldest_age, waiting, newest_landed = None, 0.0, 0, None
    # os.scandir lists the folder; each `entry` has a name and file details.
    for entry in os.scandir(landing):
        # Ignore anything that is not a feed file (events_....csv).
        if not (entry.name.startswith("events_") and entry.name.endswith(".csv")):
            continue
        # The file's last-modified time is treated as its landing time.
        landed = dt.datetime.fromtimestamp(entry.stat().st_mtime, UTC)
        # Track the newest landing time; feed_silent is based on it.
        if newest_landed is None or landed > newest_landed:
            newest_landed = landed
        # Already committed: it is not waiting, so skip the rest.
        if entry.name in done:
            continue
        # Otherwise the file is waiting: count it and track the oldest one.
        waiting += 1
        age = (now - landed).total_seconds()
        if age > oldest_age:
            oldest_name, oldest_age = entry.name, age
    # recent_max is None when nothing was committed; `or 0` turns None into 0.
    worst = max(oldest_age, float(recent_max or 0))
    # Build and return the result dictionary. round(x, 1) keeps one decimal.
    # The last entry uses a conditional expression: the number if a file was
    # seen, otherwise None.
    return {"worst_s": round(worst, 1), "waiting_files": waiting, "oldest_waiting": oldest_name,
            "oldest_waiting_age_s": round(oldest_age, 1),
            "committed_since_last_check": recent_n, "worst_committed_s": float(recent_max or 0),
            "last_commit_at": last_commit,
            "feed_silent_s": round((now - newest_landed).total_seconds(), 1) if newest_landed else None}


def send(args, subject: str, body: str) -> None:
    """Send one plain-text email to the on-call address.

    Why it exists: the one place mail is sent, shared by both alerts.

    Inputs:
        args: the parsed command-line options; uses mail_from, mail_to,
            smtp_host and smtp_port.
        subject: the subject line.
        body: the message text.

    Output: nothing (None).
    Side effects: opens a network connection to the SMTP server (the mail
    server) and sends the message. Raises an error if the server is
    unreachable within 10 seconds.
    """
    # Build the message object piece by piece.
    msg = EmailMessage()
    msg["From"] = args.mail_from
    msg["To"] = args.mail_to
    msg["Subject"] = subject
    msg.set_content(body)
    # smtplib.SMTP connects to the mail server. `with` closes the connection
    # for us when the block ends. timeout=10 means give up after 10 seconds.
    with smtplib.SMTP(args.smtp_host, args.smtp_port, timeout=10) as smtp:
        smtp.send_message(msg)


class Alert:
    """One alert and its memory: decides when to fire, repeat and clear.

    A class bundles some data (the settings below) with functions that use it
    (called methods). Each alert is one object made from this class: the
    freshness alert and the feed_silent alert here, and one per product
    category in cart_stall_alert.py.

    The four states and moves (see the module docstring for the picture):
      fire        not firing and bad on `confirm_checks` checks in a row.
                  Sends the first mail.
      repeat      already firing, still bad, and at least `repeat_s` seconds
                  since the last mail. Sends a reminder. Never more often.
      clear       firing but good, and good without a break for
                  `clear_after_s` seconds. Sends a "resolved" mail.
      feed_silent is not a move but a second alert of this same class that
                  watches "seconds since a file last landed".
    Anything else is "do nothing": for example a single bad check, or a
    firing alert that is still bad before the repeat time is up.
    """

    def __init__(self, name: str, threshold_s: float, confirm_checks: int, repeat_s: float,
                 clear_after_s: float):
        """Store the settings for one alert. Runs when `Alert(...)` is called.

        Inputs:
            name: label used in the database and mails, for example "freshness".
            threshold_s: limit in seconds; a value above it is "bad".
            confirm_checks: how many bad checks in a row before firing (2 means
                one slow check alone never pages anyone).
            repeat_s: minimum seconds between reminder mails while firing.
            clear_after_s: seconds of good readings needed before "resolved".
        Output: none (it fills in the new object). `self` is the object itself.
        """
        self.name, self.threshold_s = name, threshold_s
        self.confirm_checks, self.repeat_s, self.clear_after_s = confirm_checks, repeat_s, clear_after_s
        # How many bad checks in a row so far. Kept only in memory: a restart
        # begins at 0, but the firing flag itself is saved in the database.
        self.over_count = 0

    def step(self, conn, args, value: float | None, detail: str, over: bool | None = None,
             window_start: dt.datetime | None = None) -> None:
        """Run one check for this alert: update the state and send mail if needed.

        Why it exists: this is the whole state machine. main() calls it once
        per check per alert.

        Inputs:
            conn: open PostgreSQL connection (in autocommit mode).
            args: parsed options, used for sending mail.
            value: the number just measured, for example 41.2 seconds, or None
                if it could not be measured.
            detail: a sentence of extra facts, put in the mail and the log.
            over: optional. True means "bad this time". When left as None the
                rule is "value is above threshold_s".
            window_start: optional time the measured window began; saved in
                the log for the cart-stall alert.

        Output: nothing (None).

        Side effects: reads and updates live.alert_state; adds a row to
        live.alert_log and sends an email when it fires, repeats or clears;
        writes a warning line to the log. All the database work is in one
        transaction, so it is saved completely or not at all.
        """
        # over: callers whose "bad" is not "value above threshold" (the cart-stall alert)
        # pass it in.
        # window_start: logged so the cart-stall alert can keep stalled minutes out of its
        # baseline.
        now = _now()
        # `with conn.transaction()`: everything inside is saved together at
        # the end, or undone together if an error happens part-way.
        with conn.transaction():
            cur = conn.cursor()
            # SQL: make sure this alert has a row in live.alert_state. If the
            # row already exists (ON CONFLICT), do nothing. Other columns take
            # their defaults (not firing).
            cur.execute("INSERT INTO live.alert_state (alert_name) VALUES (%s) ON CONFLICT DO NOTHING",
                        (self.name,))
            # SQL: read this alert's saved state. FOR UPDATE locks the row
            # until the transaction ends, so two copies of the checker cannot
            # change it at the same moment. The columns are: firing (yes/no),
            # since (when it started firing), last_sent_at (last mail time)
            # and healthy_since (when the good run began).
            cur.execute("""SELECT firing, since, last_sent_at, healthy_since FROM live.alert_state
                           WHERE alert_name = %s FOR UPDATE""", (self.name,))
            # Tuple unpacking: one result row, four values, four variables.
            firing, since, last_sent, healthy_since = cur.fetchone()
            # Work out "is this reading bad?" if the caller did not say.
            # A missing value (None) is never bad.
            if over is None:
                over = value is not None and value > self.threshold_s
            # Count bad checks in a row: add 1 if bad, reset to 0 if good.
            # (This is a conditional expression: A if condition else B.)
            self.over_count = self.over_count + 1 if over else 0
            # `action` stays None unless one of the three moves below happens.
            action = None
            if not firing and self.over_count >= self.confirm_checks:
                # FIRE: was quiet, now bad often enough in a row. Record the
                # start time and forget any earlier good run.
                firing, since, healthy_since, action = True, now, None, "fire"
            elif firing and over:
                # Still bad while firing: the good run (if any) is broken.
                healthy_since = None
                # REPEAT: remind only if enough time has passed since the
                # last mail. Otherwise stay silent.
                if (now - last_sent).total_seconds() >= self.repeat_s:
                    action = "repeat"
            elif firing and not over:
                # Good reading while firing. Start the "good for how long"
                # clock if it is not already running (`x or now` means "keep x
                # if it has a value, otherwise use now").
                healthy_since = healthy_since or now
                # CLEAR: good for long enough without a break. This waiting
                # time stops an alert flapping on and off around the limit.
                if (now - healthy_since).total_seconds() >= self.clear_after_s:
                    action, firing = "clear", False
            if action:
                # Send the mail first, then log it. If the mail fails, the
                # error stops the transaction and nothing is saved, so the
                # next check will try again.
                self._notify(args, action, value, since, now, detail)
                # SQL: add one row to the alert history table.
                cur.execute("INSERT INTO live.alert_log (alert_name, action, value_s, detail, window_start) "
                            "VALUES (%s, %s, %s, %s, %s)", (self.name, action, value, detail, window_start))
                # Also print a warning line to the log. The f-string builds a
                # logger name such as "alert.freshness"; %s are filled in from
                # the values after the message text.
                logging.getLogger(f"alert.{self.name}").warning("%s value=%s %s", action.upper(), value, detail)
                # Remember when we last mailed, for the repeat rule.
                last_sent = now
            # SQL: save the new state (firing or not, when it started, last
            # mail time, last value, start of the good run). `since` is
            # cleared to NULL when the alert is no longer firing.
            cur.execute("""UPDATE live.alert_state SET firing = %s, since = %s, last_sent_at = %s,
                           last_value_s = %s, healthy_since = %s WHERE alert_name = %s""",
                        (firing, since if firing else None, last_sent,
                         value, healthy_since, self.name))

    def _notify(self, args, action, value, since, now, detail):
        """Write the email for one alert move and send it.

        Why it exists: turns the state machine's decision into words an
        on-call person can act on. A leading underscore in a name is the
        Python habit for "internal: only used inside this class". The
        cart-stall alert replaces this method with its own wording.

        Inputs:
            args: parsed options (mail settings).
            action: "fire", "repeat" or "clear".
            value: the measured number, for example 41.2.
            since: when the alert began firing (None if unknown).
            now: the current time.
            detail: extra facts to print at the end of the mail.

        Output: nothing. Side effect: sends one email through send().
        """
        # How long the problem has lasted, in minutes with one decimal.
        # `:.1f` means "one digit after the decimal point".
        lasted = f"{(now - since).total_seconds() / 60:.1f} min" if since else "n/a"
        # The headline sentence depends on which alert this is.
        if self.name == "freshness":
            what = (f"Live shopper numbers are {value:.0f} s behind the feed "
                    f"(limit {self.threshold_s:.0f} s).")
        else:
            what = f"No feed file has landed for {value:.0f} s (limit {self.threshold_s:.0f} s)."
        # A dictionary maps each action to its subject line; [action] at the
        # end picks the one we need.
        subject = {
            "fire": f"[Kloud Kart live] FIRING {self.name}: {what}",
            "repeat": f"[Kloud Kart live] STILL FIRING {self.name} ({lasted}): {what}",
            "clear": f"[Kloud Kart live] RESOLVED {self.name} after {lasted}",
        }[action]
        # Build the body as a list of lines, then join them with new-line
        # characters. The `... if action != "clear" else ...` parts choose
        # different wording for "resolved" mails than for firing mails.
        body = "\n".join([
            what if action != "clear" else f"Back within {self.threshold_s:.0f} s for "
                                           f"{self.clear_after_s:.0f} s. It lasted {lasted}.",
            "",
            f"Detail: {detail}",
            f"Started: {since.isoformat(timespec='seconds') if since else 'n/a'}   Now: {now.isoformat(timespec='seconds')}",
        ] + ([
            "",
            "Who acts: the data engineer on call for the live pipeline.",
            r"First step: .\kk.ps1 status   (is the job running? when did it last commit?)",
            f"Then follow {RUNBOOK}.",
            "Until resolved, tell Nana's team the live scoreboard is behind by the figure above.",
        ] if action != "clear" else [
            "",
            "Tell Nana's team the live scoreboard is current again. Nothing was lost while it was behind.",
        ]))
        send(args, subject, body)


def main() -> int:
    """Start the freshness checker and keep checking until it is stopped.

    Why it exists: the program's entry point. It reads the options, connects
    to the database, builds the two alerts and loops forever.

    Inputs: command-line options, all optional (defaults in brackets):
        --source-dir (live): sub-folder of the landing folder to watch.
        --check-seconds (10): time between checks.
        --threshold-seconds (30): freshness limit.
        --confirm-checks (2): bad checks in a row before firing.
        --silent-seconds (120): feed_silent limit.
        --repeat-minutes (15): minutes between reminder mails.
        --clear-after-seconds (60): good time needed to clear.
        --smtp-host / --smtp-port / --mail-to / --mail-from: mail settings;
            their defaults come from environment variables if set.
    It also needs the environment variable LANDING_DIR and the PostgreSQL
    connection variables (PGHOST, PGPASSWORD and so on).

    Output: the loop never ends normally, so it never returns. The `-> int`
    and `return` are the usual exit-code habit (0 means success).
    Side effects: database writes, emails, log output, sleeping.
    """
    # argparse: declare each option with add_argument; parse_args() reads
    # what was typed and fills `args`, for example args.check_seconds.
    ap = argparse.ArgumentParser()
    ap.add_argument("--source-dir", default="live")
    ap.add_argument("--check-seconds", type=float, default=10.0)
    ap.add_argument("--threshold-seconds", type=float, default=30.0)
    ap.add_argument("--confirm-checks", type=int, default=2)
    ap.add_argument("--silent-seconds", type=float, default=120.0)
    ap.add_argument("--repeat-minutes", type=float, default=15.0)
    ap.add_argument("--clear-after-seconds", type=float, default=60.0)
    ap.add_argument("--smtp-host", default=os.environ.get("ALERT_SMTP_HOST", "mailpit"))
    ap.add_argument("--smtp-port", type=int, default=int(os.environ.get("ALERT_SMTP_PORT", "1025")))
    ap.add_argument("--mail-to", default=os.environ.get("ALERT_TO", "data-oncall@kloudkart.example"))
    ap.add_argument("--mail-from", default=os.environ.get("ALERT_FROM", "live-pipeline@kloudkart.example"))
    args = ap.parse_args()
    # Send log lines to standard output with a timestamp, level and logger
    # name. Setting converter to gmtime makes the timestamps UTC.
    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.Formatter.converter = time.gmtime

    # os.environ is a dictionary of environment variables; os.path.join glues
    # folder names together.
    landing = os.path.join(os.environ["LANDING_DIR"], args.source_dir)
    # Alert 1: "freshness". Bad when the worst delay is above the limit.
    freshness = Alert("freshness", args.threshold_seconds, args.confirm_checks, args.repeat_minutes * 60,
                      args.clear_after_seconds)
    # Alert 2: "feed_silent". The value is seconds since a file last landed;
    # one bad check is enough (confirm_checks=1) because 2 minutes of
    # silence is already long.
    silent = Alert("feed_silent", args.silent_seconds, 1, args.repeat_minutes * 60,
                   args.clear_after_seconds)
    # autocommit=True: each SQL statement is saved at once, unless we open
    # our own transaction (as Alert.step does). Connection settings come from
    # PG* environment variables.
    conn = psycopg.connect(application_name="kloudkart-freshness-alert", autocommit=True)
    log.info("checking %s every %.0f s; limit %.0f s; mail to %s via %s:%s", landing,
             args.check_seconds, args.threshold_seconds, args.mail_to, args.smtp_host, args.smtp_port)
    # Time of the previous check; measure() counts commits made after it.
    last_check = _now()
    # Counts loops, so we log a heartbeat line only every 6th check.
    beat = 0
    while True:
        started = _now()
        m = measure(conn, landing, last_check)
        last_check = started
        # Sentence of facts for the mail and the log. In an f-string, {x:.1f}
        # means one decimal place and m['name'] reads a dictionary entry.
        detail = (f"{m['waiting_files']} file(s) waiting, oldest {m['oldest_waiting']} "
                  f"({m['oldest_waiting_age_s']} s); worst committed since last check "
                  f"{m['worst_committed_s']:.1f} s; last commit {m['last_commit_at']}")
        # Feed each alert its reading; each decides for itself what to do.
        freshness.step(conn, args, m["worst_s"], detail)
        silent.step(conn, args, m["feed_silent_s"], f"last file landed {m['feed_silent_s']} s ago")
        beat += 1
        # % is the remainder after division: true on every 6th check.
        if beat % 6 == 0:
            log.info("check worst_s=%s waiting=%s feed_silent_s=%s", m["worst_s"],
                     m["waiting_files"], m["feed_silent_s"])
        # Sleep for what is left of the check interval, so checks start every
        # check_seconds however long this one took. max(0.0, ...) stops a
        # negative sleep when the check took longer than the interval.
        time.sleep(max(0.0, args.check_seconds - (_now() - started).total_seconds()))


# This runs main() only when the file is started directly (python
# freshness_alert.py), not when another file imports it. sys.exit passes the
# return value to the operating system as the exit code.
if __name__ == "__main__":
    sys.exit(main())

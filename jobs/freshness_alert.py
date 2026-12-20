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
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import smtplib
import sys
import time
from email.message import EmailMessage

import psycopg

log = logging.getLogger("freshness_alert")
UTC = dt.timezone.utc

RUNBOOK = "runbook.md, section 'The freshness alert fired'"


def _now() -> dt.datetime:
    return dt.datetime.now(UTC)


def measure(conn, landing: str, since: dt.datetime) -> dict:
    with conn.cursor() as cur:
        cur.execute("SELECT file_name FROM live.ingested_files")
        done = {r[0] for r in cur.fetchall()}
        cur.execute("""
            SELECT MAX(EXTRACT(EPOCH FROM committed_at - landed_at)), COUNT(*)
            FROM live.ingested_files WHERE committed_at > %s""", (since,))
        recent_max, recent_n = cur.fetchone()
        cur.execute("SELECT MAX(committed_at) FROM live.batches")
        last_commit = cur.fetchone()[0]
    now = _now()
    oldest_name, oldest_age, waiting, newest_landed = None, 0.0, 0, None
    for entry in os.scandir(landing):
        if not (entry.name.startswith("events_") and entry.name.endswith(".csv")):
            continue
        landed = dt.datetime.fromtimestamp(entry.stat().st_mtime, UTC)
        if newest_landed is None or landed > newest_landed:
            newest_landed = landed
        if entry.name in done:
            continue
        waiting += 1
        age = (now - landed).total_seconds()
        if age > oldest_age:
            oldest_name, oldest_age = entry.name, age
    worst = max(oldest_age, float(recent_max or 0))
    return {"worst_s": round(worst, 1), "waiting_files": waiting, "oldest_waiting": oldest_name,
            "oldest_waiting_age_s": round(oldest_age, 1),
            "committed_since_last_check": recent_n, "worst_committed_s": float(recent_max or 0),
            "last_commit_at": last_commit,
            "feed_silent_s": round((now - newest_landed).total_seconds(), 1) if newest_landed else None}


def send(args, subject: str, body: str) -> None:
    msg = EmailMessage()
    msg["From"] = args.mail_from
    msg["To"] = args.mail_to
    msg["Subject"] = subject
    msg.set_content(body)
    with smtplib.SMTP(args.smtp_host, args.smtp_port, timeout=10) as smtp:
        smtp.send_message(msg)


class Alert:
    def __init__(self, name: str, threshold_s: float, confirm_checks: int, repeat_s: float,
                 clear_after_s: float):
        self.name, self.threshold_s = name, threshold_s
        self.confirm_checks, self.repeat_s, self.clear_after_s = confirm_checks, repeat_s, clear_after_s
        self.over_count = 0

    def step(self, conn, args, value: float | None, detail: str, over: bool | None = None,
             window_start: dt.datetime | None = None) -> None:
        # over: callers whose "bad" is not "value above threshold" (the cart-stall alert) pass it in.
        # window_start: logged so the cart-stall alert can keep stalled minutes out of its baseline.
        now = _now()
        with conn.transaction():
            cur = conn.cursor()
            cur.execute("INSERT INTO live.alert_state (alert_name) VALUES (%s) ON CONFLICT DO NOTHING",
                        (self.name,))
            cur.execute("""SELECT firing, since, last_sent_at, healthy_since FROM live.alert_state
                           WHERE alert_name = %s FOR UPDATE""", (self.name,))
            firing, since, last_sent, healthy_since = cur.fetchone()
            if over is None:
                over = value is not None and value > self.threshold_s
            self.over_count = self.over_count + 1 if over else 0
            action = None
            if not firing and self.over_count >= self.confirm_checks:
                firing, since, healthy_since, action = True, now, None, "fire"
            elif firing and over:
                healthy_since = None
                if (now - last_sent).total_seconds() >= self.repeat_s:
                    action = "repeat"
            elif firing and not over:
                healthy_since = healthy_since or now
                if (now - healthy_since).total_seconds() >= self.clear_after_s:
                    action, firing = "clear", False
            if action:
                self._notify(args, action, value, since, now, detail)
                cur.execute("INSERT INTO live.alert_log (alert_name, action, value_s, detail, window_start) "
                            "VALUES (%s, %s, %s, %s, %s)", (self.name, action, value, detail, window_start))
                logging.getLogger(f"alert.{self.name}").warning("%s value=%s %s", action.upper(), value, detail)
                last_sent = now
            cur.execute("""UPDATE live.alert_state SET firing = %s, since = %s, last_sent_at = %s,
                           last_value_s = %s, healthy_since = %s WHERE alert_name = %s""",
                        (firing, since if firing else None, last_sent,
                         value, healthy_since, self.name))

    def _notify(self, args, action, value, since, now, detail):
        lasted = f"{(now - since).total_seconds() / 60:.1f} min" if since else "n/a"
        if self.name == "freshness":
            what = (f"Live shopper numbers are {value:.0f} s behind the feed "
                    f"(limit {self.threshold_s:.0f} s).")
        else:
            what = f"No feed file has landed for {value:.0f} s (limit {self.threshold_s:.0f} s)."
        subject = {
            "fire": f"[Kloud Kart live] FIRING {self.name}: {what}",
            "repeat": f"[Kloud Kart live] STILL FIRING {self.name} ({lasted}): {what}",
            "clear": f"[Kloud Kart live] RESOLVED {self.name} after {lasted}",
        }[action]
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
    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.Formatter.converter = time.gmtime

    landing = os.path.join(os.environ["LANDING_DIR"], args.source_dir)
    freshness = Alert("freshness", args.threshold_seconds, args.confirm_checks, args.repeat_minutes * 60,
                      args.clear_after_seconds)
    silent = Alert("feed_silent", args.silent_seconds, 1, args.repeat_minutes * 60,
                   args.clear_after_seconds)
    conn = psycopg.connect(application_name="kloudkart-freshness-alert", autocommit=True)
    log.info("checking %s every %.0f s; limit %.0f s; mail to %s via %s:%s", landing,
             args.check_seconds, args.threshold_seconds, args.mail_to, args.smtp_host, args.smtp_port)
    last_check = _now()
    beat = 0
    while True:
        started = _now()
        m = measure(conn, landing, last_check)
        last_check = started
        detail = (f"{m['waiting_files']} file(s) waiting, oldest {m['oldest_waiting']} "
                  f"({m['oldest_waiting_age_s']} s); worst committed since last check "
                  f"{m['worst_committed_s']:.1f} s; last commit {m['last_commit_at']}")
        freshness.step(conn, args, m["worst_s"], detail)
        silent.step(conn, args, m["feed_silent_s"], f"last file landed {m['feed_silent_s']} s ago")
        beat += 1
        if beat % 6 == 0:
            log.info("check worst_s=%s waiting=%s feed_silent_s=%s", m["worst_s"],
                     m["waiting_files"], m["feed_silent_s"])
        time.sleep(max(0.0, args.check_seconds - (_now() - started).total_seconds()))


if __name__ == "__main__":
    sys.exit(main())

"""Freshness alert: email the on-call engineer when landed data is not queryable within 30 s.

Runs as its own process, never inside the streaming job, so a dead job cannot
silence its own alert. Every check measures the freshness lag, the worse of:
- the age of the oldest file in the landing folder that is not yet in
  activity.file_ingestion_log, which catches a stopped or stuck job, whose
  files simply wait;
- the worst landed-to-queryable time of the files committed since the last
  check, which catches a slow job between two checks.

The alert has two states. It sends one email when it fires, one when it clears,
and a reminder at a long interval while it stays firing: one outage, or one
flash sale that runs hot, gives one firing email and one cleared email, not one
email per check.

    docker compose exec spark python3 /opt/kloudkart/jobs/freshness_alert.py

Settings are environment variables; the defaults below are the defended values.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import smtplib
import time
from email.message import EmailMessage
from pathlib import Path

from database import connect_database

LANDING_DIR = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
FEED_FILE_GLOB = "events_*.csv"  # same files the streaming job reads

# The freshness bar from the brief: rows queryable within 30 s of their file landing.
THRESHOLD_SECONDS = float(os.environ.get("FRESHNESS_THRESHOLD_SECONDS", "30"))
# A breach is noticed at most one interval late. 10 s is a third of the bar and
# costs one small query and one folder listing per check.
CHECK_INTERVAL_SECONDS = float(os.environ.get("FRESHNESS_CHECK_INTERVAL_SECONDS", "10"))
# Fire on the first breach: a file older than 30 s has already missed the
# target. Clear only after this many healthy checks in a row (30 s), so a lag
# that hovers around 30 s during a flash sale stays one incident instead of
# firing and clearing every few checks.
HEALTHY_CHECKS_TO_CLEAR = int(os.environ.get("FRESHNESS_HEALTHY_CHECKS_TO_CLEAR", "3"))
# While firing, remind every 30 min: often enough that an unhandled alert is
# not forgotten, rare enough not to be filtered out during a long incident.
REMINDER_INTERVAL_SECONDS = float(os.environ.get("FRESHNESS_REMINDER_INTERVAL_SECONDS", "1800"))

SMTP_HOST = os.environ.get("ALERT_SMTP_HOST", "mailpit")  # the compose alerts profile
SMTP_PORT = int(os.environ.get("ALERT_SMTP_PORT", "1025"))
ALERT_FROM = os.environ.get("ALERT_FROM", "kloudkart-pipeline@kloudkart.example")
ALERT_TO = os.environ.get("ALERT_TO", "data-oncall@kloudkart.example")

STORED_AMONG = """
    SELECT source_file FROM activity.file_ingestion_log WHERE source_file = ANY(%(names)s)
"""
COMMITTED_SINCE = """
    SELECT now() AS checked_at,
           count(*) FILTER (WHERE committed_at > %(since)s) AS files_committed,
           max(extract(epoch FROM committed_at - landed_at)) FILTER (WHERE committed_at > %(since)s) AS worst_latency_s,
           max(committed_at) AS last_commit
    FROM activity.file_ingestion_log
"""

FIRST_RESPONSE = """\
Who acts: the on-call data engineer for the shopper-activity pipeline.

First steps:
1. Is the streaming job running?
   docker compose exec spark pgrep -f stream_job.py
   If not, start it (README, Streaming job). It resumes from its checkpoint
   and catches up without double counting.
2. If it is running, read its last log lines. A "progress batch=" line shows
   which step is slow: latestOffset (listing the landing folder), addBatch
   (processing and the database write), walCommit/commitOffsets (checkpoint).
3. Is PostgreSQL up?  docker compose ps db
4. If the lag is not falling within 15 minutes, tell the Operations analyst
   that the live dashboard is behind, and by how much.
"""

log = logging.getLogger("freshness_alert")


def pending_files() -> list[tuple[str, float]]:
    """(name, modification time) of every feed file in the landing folder."""
    found = []
    for path in LANDING_DIR.glob(FEED_FILE_GLOB):
        try:
            found.append((path.name, path.stat().st_mtime))
        except FileNotFoundError:
            pass  # archived by the job between listing and stat: already stored
    return found


def measure(connection, since: dt.datetime) -> dict:
    """One check: the freshness lag now, and what it is made of."""
    landed = pending_files()
    stored = {row[0] for row in connection.execute(STORED_AMONG, {"names": [name for name, _ in landed]})}
    waiting = [(name, mtime) for name, mtime in landed if name not in stored]
    checked_at, files_committed, worst_latency, last_commit = connection.execute(
        COMMITTED_SINCE, {"since": since}).fetchone()
    oldest_waiting_age = max((time.time() - mtime for _, mtime in waiting), default=0.0)
    return {
        "checked_at": checked_at,
        "files_waiting": len(waiting),
        "oldest_waiting_s": oldest_waiting_age,
        "oldest_waiting_file": min(waiting, key=lambda item: item[1])[0] if waiting else "",
        "files_committed": files_committed,
        "worst_committed_s": float(worst_latency or 0.0),
        "last_commit": last_commit,
        "lag_s": max(oldest_waiting_age, float(worst_latency or 0.0)),
    }


def send(subject: str, body: str) -> None:
    message = EmailMessage()
    message["From"], message["To"], message["Subject"] = ALERT_FROM, ALERT_TO, subject
    message.set_content(body)
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as smtp:
        smtp.send_message(message)


def describe(check: dict) -> str:
    if check["files_waiting"] < 0:
        return (f"The database could not be read, so freshness is unknown.\n"
                f"Checked at: {check['checked_at']}\n")
    return (f"Freshness lag: {check['lag_s']:.1f} s (threshold {THRESHOLD_SECONDS:.0f} s)\n"
            f"Files landed but not yet queryable: {check['files_waiting']}"
            + (f", oldest {check['oldest_waiting_file']} waiting {check['oldest_waiting_s']:.1f} s\n"
               if check["files_waiting"] else "\n")
            + f"Files committed since the last check: {check['files_committed']}, "
            f"worst landed-to-queryable {check['worst_committed_s']:.1f} s\n"
            f"Last batch committed at: {check['last_commit']}\n"
            f"Checked at: {check['checked_at']}\n")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    log.info("starting: threshold=%.0fs interval=%.0fs clear_after=%d checks reminder=%.0fs to=%s via %s:%d",
             THRESHOLD_SECONDS, CHECK_INTERVAL_SECONDS, HEALTHY_CHECKS_TO_CLEAR,
             REMINDER_INTERVAL_SECONDS, ALERT_TO, SMTP_HOST, SMTP_PORT)
    firing_since: dt.datetime | None = None
    last_sent = 0.0
    healthy_in_a_row = 0
    worst_while_firing = 0.0
    since = dt.datetime.now(dt.timezone.utc)
    while True:
        started = time.monotonic()
        try:
            with connect_database() as connection:
                check = measure(connection, since)
            since = check["checked_at"]
        except Exception:  # an unreachable database is itself a reason to alert
            log.exception("check failed: the database cannot be read")
            check = {"checked_at": dt.datetime.now(dt.timezone.utc), "lag_s": float("inf"),
                     "files_waiting": -1, "oldest_waiting_s": 0.0, "oldest_waiting_file": "",
                     "files_committed": 0, "worst_committed_s": 0.0, "last_commit": "unknown (database unreachable)"}
        breached = check["lag_s"] > THRESHOLD_SECONDS
        state = "FIRING" if firing_since else "OK"
        log.info("check state=%s lag=%.1fs waiting=%d oldest_waiting=%.1fs committed=%d worst_committed=%.1fs",
                 state, check["lag_s"], check["files_waiting"], check["oldest_waiting_s"],
                 check["files_committed"], check["worst_committed_s"])
        try:
            if firing_since is None and breached:
                send(f"[FIRING] Kloud Kart shopper data is {check['lag_s']:.0f} s behind (bar {THRESHOLD_SECONDS:.0f} s)",
                     "Shopper events are not queryable within the freshness bar.\n\n"
                     + describe(check) + "\n" + FIRST_RESPONSE)
                firing_since, last_sent, healthy_in_a_row = check["checked_at"], time.monotonic(), 0
                worst_while_firing = check["lag_s"]
                log.warning("FIRING: alert sent to %s", ALERT_TO)
            elif firing_since is not None:
                worst_while_firing = max(worst_while_firing, check["lag_s"])
                healthy_in_a_row = 0 if breached else healthy_in_a_row + 1
                if healthy_in_a_row >= HEALTHY_CHECKS_TO_CLEAR:
                    send(f"[CLEARED] Kloud Kart shopper data is fresh again ({check['lag_s']:.0f} s behind)",
                         f"Freshness is back under {THRESHOLD_SECONDS:.0f} s for {HEALTHY_CHECKS_TO_CLEAR} checks in a row.\n"
                         f"Firing since: {firing_since}\nWorst lag while firing: {worst_while_firing:.1f} s\n\n"
                         + describe(check))
                    log.warning("CLEARED: recovery sent to %s after firing since %s", ALERT_TO, firing_since)
                    firing_since = None
                elif time.monotonic() - last_sent >= REMINDER_INTERVAL_SECONDS:
                    send(f"[STILL FIRING] Kloud Kart shopper data is {check['lag_s']:.0f} s behind",
                         f"Firing since: {firing_since}\nWorst lag so far: {worst_while_firing:.1f} s\n\n"
                         + describe(check) + "\n" + FIRST_RESPONSE)
                    last_sent = time.monotonic()
                    log.warning("STILL FIRING: reminder sent to %s", ALERT_TO)
        except OSError:
            # Mail not delivered: the state is left as it was, so the next check sends again.
            log.exception("could not deliver the alert email via %s:%d", SMTP_HOST, SMTP_PORT)
        time.sleep(max(0.0, CHECK_INTERVAL_SECONDS - (time.monotonic() - started)))


if __name__ == "__main__":
    main()

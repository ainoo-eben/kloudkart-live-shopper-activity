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
from dataclasses import dataclass
from email.message import EmailMessage
from pathlib import Path

from database import connect_database
from settings import FEED_FILE_GLOB, FRESHNESS_TARGET_SECONDS, LANDING_DIR, setup_logging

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
# A mail server that does not answer within 10 s (one check interval) is treated
# as down: the email is retried at the next check.
SMTP_TIMEOUT_SECONDS = CHECK_INTERVAL_SECONDS

STORED_AMONG = """
    SELECT source_file FROM activity.file_ingestion_log WHERE source_file = ANY(%(names)s)
"""
# Files committed since the previous check's high-water mark: the latest
# committed_at it saw. One job writes batches one after another, so every file
# with a later committed_at was committed after that check read the table. The
# first check (since is NULL) only sets the mark: history is not this check's lag.
COMMITTED_SINCE = """
    SELECT now() AS checked_at,
           count(*) FILTER (WHERE committed_at > %(since)s) AS files_committed,
           max(extract(epoch FROM committed_at - landed_at)) FILTER (WHERE committed_at > %(since)s) AS worst_latency_s,
           max(committed_at) AS last_commit
    FROM activity.file_ingestion_log
"""

FIRST_RESPONSE = """\
Who acts: the on-call data engineer for the shopper-activity pipeline.
Follow docs/runbook.md, section 4 (the freshness alert fired). In short:

1. Is the streaming job running?
   docker compose exec spark pgrep -af stream_job.py
   No output means it is not running: follow runbook section 5. It resumes
   from its checkpoint and catches up without double counting.
2. If it is running, read its last "progress batch=" lines (runbook section 2)
   to see which step is slow: latestOffset (listing the landing folder),
   addBatch (processing and the database write), walCommit/commitOffsets
   (checkpoint).
3. Is PostgreSQL up?  docker compose ps db
4. If the lag is not falling within 15 minutes, tell the Operations analyst
   that the live dashboard is behind, and by how much.
"""

log = logging.getLogger("freshness_alert")


def pending_files() -> list[tuple[str, float]]:
    """(name, modification time) of every feed file in the landing folder."""
    found = []
    for path in Path(LANDING_DIR).glob(FEED_FILE_GLOB):
        try:
            found.append((path.name, path.stat().st_mtime))
        except FileNotFoundError:
            pass  # archived by the job between listing and stat: already stored
    return found


@dataclass(frozen=True)
class Check:
    """One freshness check: the lag and what it is made of."""

    checked_at: dt.datetime
    db_ok: bool
    lag_s: float
    files_waiting: int = 0
    oldest_waiting_s: float = 0.0
    oldest_waiting_file: str = ""
    files_committed: int = 0
    worst_committed_s: float = 0.0
    last_commit: dt.datetime | None = None


def measure(connection, since: dt.datetime | None) -> Check:
    """Measure the freshness lag now: the worse of the oldest waiting file and the slowest recent commit."""
    landed = pending_files()
    stored = {row[0] for row in connection.execute(STORED_AMONG, {"names": [name for name, _ in landed]})}
    waiting = [(name, mtime) for name, mtime in landed if name not in stored]
    checked_at, files_committed, worst_latency, last_commit = connection.execute(
        COMMITTED_SINCE, {"since": since}
    ).fetchone()
    oldest_waiting_age = max((time.time() - mtime for _, mtime in waiting), default=0.0)
    worst_committed = float(worst_latency or 0.0)
    return Check(
        checked_at=checked_at,
        db_ok=True,
        lag_s=max(oldest_waiting_age, worst_committed),
        files_waiting=len(waiting),
        oldest_waiting_s=oldest_waiting_age,
        oldest_waiting_file=min(waiting, key=lambda item: item[1])[0] if waiting else "",
        files_committed=files_committed,
        worst_committed_s=worst_committed,
        last_commit=last_commit,
    )


def safe_measure(since: dt.datetime | None) -> Check:
    """measure(), or a breach when the database cannot be read: an unreadable database is itself a reason to alert."""
    try:
        with connect_database() as connection:
            return measure(connection, since)
    except Exception:
        log.exception("check failed: the database cannot be read")
        return Check(checked_at=dt.datetime.now(dt.timezone.utc), db_ok=False, lag_s=float("inf"))


def send(subject: str, body: str) -> None:
    message = EmailMessage()
    message["From"], message["To"], message["Subject"] = ALERT_FROM, ALERT_TO, subject
    message.set_content(body)
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=SMTP_TIMEOUT_SECONDS) as smtp:
        smtp.send_message(message)


def headline(check: Check) -> str:
    """How far behind the data is, for an email subject: "is N s behind", or why it is unknown."""
    if not check.db_ok:
        return "freshness is unknown: the database cannot be read"
    return f"is {check.lag_s:.0f} s behind"


def worst_lag(seconds: float) -> str:
    """The worst lag seen while firing; infinite means a check could not read the database."""
    return "unknown (the database could not be read)" if seconds == float("inf") else f"{seconds:.1f} s"


def describe(check: Check) -> str:
    if not check.db_ok:
        return f"The database could not be read, so freshness is unknown.\nChecked at: {check.checked_at}\n"
    waiting = (
        f", oldest {check.oldest_waiting_file} waiting {check.oldest_waiting_s:.1f} s\n"
        if check.files_waiting
        else "\n"
    )
    return (
        f"Freshness lag: {check.lag_s:.1f} s (threshold {FRESHNESS_TARGET_SECONDS:.0f} s)\n"
        f"Files landed but not yet queryable: {check.files_waiting}{waiting}"
        f"Files committed since the last check: {check.files_committed}, "
        f"worst landed-to-queryable {check.worst_committed_s:.1f} s\n"
        f"Last batch committed at: {check.last_commit}\n"
        f"Checked at: {check.checked_at}\n"
    )


class AlertState:
    """OK or FIRING.

    Fires on the first breach, clears after HEALTHY_CHECKS_TO_CLEAR healthy checks, and reminds while firing.
    """

    def __init__(self) -> None:
        self.firing_since: dt.datetime | None = None
        self.last_sent = 0.0
        self.healthy_in_a_row = 0
        self.worst_while_firing = 0.0

    def step(self, check: Check) -> None:
        """Act on one check. If an email cannot be sent, the state is not changed, so the next check sends it again."""
        breached = check.lag_s > FRESHNESS_TARGET_SECONDS
        if self.firing_since is None:
            if breached:
                self._fire(check)
            return
        self.worst_while_firing = max(self.worst_while_firing, check.lag_s)
        self.healthy_in_a_row = 0 if breached else self.healthy_in_a_row + 1
        if self.healthy_in_a_row >= HEALTHY_CHECKS_TO_CLEAR:
            self._clear(check)
        elif time.monotonic() - self.last_sent >= REMINDER_INTERVAL_SECONDS:
            self._remind(check)

    def _fire(self, check: Check) -> None:
        send(
            f"[FIRING] Kloud Kart shopper data {headline(check)} (bar {FRESHNESS_TARGET_SECONDS:.0f} s)",
            "Shopper events are not queryable within the freshness bar.\n\n" + describe(check) + "\n" + FIRST_RESPONSE,
        )
        self.firing_since, self.last_sent, self.healthy_in_a_row = check.checked_at, time.monotonic(), 0
        self.worst_while_firing = check.lag_s
        log.warning("FIRING: alert sent to %s", ALERT_TO)

    def _clear(self, check: Check) -> None:
        send(
            f"[CLEARED] Kloud Kart shopper data is fresh again ({check.lag_s:.0f} s behind)",
            f"Freshness is back under {FRESHNESS_TARGET_SECONDS:.0f} s for {HEALTHY_CHECKS_TO_CLEAR} checks in a row.\n"
            f"Firing since: {self.firing_since}\nWorst lag while firing: {worst_lag(self.worst_while_firing)}\n\n"
            + describe(check),
        )
        log.warning("CLEARED: recovery sent to %s after firing since %s", ALERT_TO, self.firing_since)
        self.firing_since = None

    def _remind(self, check: Check) -> None:
        send(
            f"[STILL FIRING] Kloud Kart shopper data {headline(check)}",
            f"Firing since: {self.firing_since}\nWorst lag so far: {worst_lag(self.worst_while_firing)}\n\n"
            + describe(check)
            + "\n"
            + FIRST_RESPONSE,
        )
        self.last_sent = time.monotonic()
        log.warning("STILL FIRING: reminder sent to %s", ALERT_TO)


def main() -> None:
    setup_logging()
    log.info(
        "starting: threshold=%.0fs interval=%.0fs clear_after=%d checks reminder=%.0fs to=%s via %s:%d",
        FRESHNESS_TARGET_SECONDS,
        CHECK_INTERVAL_SECONDS,
        HEALTHY_CHECKS_TO_CLEAR,
        REMINDER_INTERVAL_SECONDS,
        ALERT_TO,
        SMTP_HOST,
        SMTP_PORT,
    )
    state = AlertState()
    since: dt.datetime | None = None  # high-water mark of committed_at (COMMITTED_SINCE)
    while True:
        started = time.monotonic()
        check = safe_measure(since)
        if check.last_commit is not None:
            since = check.last_commit
        log.info(
            "check state=%s lag=%.1fs waiting=%d oldest_waiting=%.1fs committed=%d worst_committed=%.1fs",
            "FIRING" if state.firing_since else "OK",
            check.lag_s,
            check.files_waiting,
            check.oldest_waiting_s,
            check.files_committed,
            check.worst_committed_s,
        )
        try:
            state.step(check)
        except OSError:
            log.exception("could not deliver the alert email via %s:%d", SMTP_HOST, SMTP_PORT)
        time.sleep(max(0.0, CHECK_INTERVAL_SECONDS - (time.monotonic() - started)))


if __name__ == "__main__":
    main()

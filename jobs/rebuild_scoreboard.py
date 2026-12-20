"""Rebuild the whole category scoreboard from the event table, in one transaction.

Safe to run at any time, including while the streaming job runs: the
scoreboard is only ever a recount of activity.shopper_events, so rebuilding it
cannot lose or double anything. It empties the table with TRUNCATE and refills
it in the same transaction. TRUNCATE locks the table until the commit, so the
streaming job's next write and analysts' queries wait for the rebuild (seconds)
and then see the new scoreboard, never a half-built one; that wait also keeps a
batch from writing between the empty and the refill. Used after a change to the scoreboard's shape
(runbook.md, Drill 2) and when the scoreboard is first added to existing data.

    docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py
"""

from __future__ import annotations

import logging

from database import connect_database
from scoreboard import SCOREBOARD_WINDOW, rebuild_all
from settings import setup_logging

log = logging.getLogger("rebuild_scoreboard")


def main() -> None:
    setup_logging()
    with connect_database() as connection:
        windows = rebuild_all(connection)
    log.info("rebuilt %d scoreboard windows of %s from activity.shopper_events", windows, SCOREBOARD_WINDOW)


if __name__ == "__main__":
    main()

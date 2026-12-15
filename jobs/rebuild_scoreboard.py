"""Rebuild the whole category scoreboard from the event table, in one transaction.

Safe to run at any time, including while the streaming job runs: the
scoreboard is only ever a recount of activity.shopper_events, so rebuilding it
cannot lose or double anything. Readers see either the old scoreboard or the
new one, never a half-built one. Used after a change to the scoreboard's shape
(runbook.md, Drill 2) and when the scoreboard is first added to existing data.

    docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py
"""

from __future__ import annotations

import logging

from database import connect_database
from scoreboard import SCOREBOARD_WINDOW, rebuild_all

log = logging.getLogger("rebuild_scoreboard")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    with connect_database() as connection:
        windows = rebuild_all(connection)
    log.info("rebuilt %d scoreboard windows of %s from activity.shopper_events", windows, SCOREBOARD_WINDOW)


if __name__ == "__main__":
    main()

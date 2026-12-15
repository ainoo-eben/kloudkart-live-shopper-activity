"""Empty every pipeline table. DESTRUCTIVE: for tests, drills and load-test steps only.

Refuses to run unless CONFIRM_RESET=yes is set, so it cannot be triggered by
accident. Export any run evidence first (runs/<run id>/query_results/), because
the file ingestion log is emptied too. It does not touch Spark checkpoints;
delete or archive those separately, following runbook.md.

    docker compose exec -e CONFIRM_RESET=yes spark python3 /opt/kloudkart/jobs/reset_tables.py
"""

from __future__ import annotations

import logging
import os
import sys

from database import connect_database

CONFIRMATION_VARIABLE = "CONFIRM_RESET"
CONFIRMATION_VALUE = "yes"
PIPELINE_TABLES = [
    "activity.shopper_events",
    "activity.quarantined_rows",
    "activity.category_scoreboard",
    "activity.file_ingestion_log",
]

log = logging.getLogger("reset_tables")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if os.environ.get(CONFIRMATION_VARIABLE) != CONFIRMATION_VALUE:
        log.error("refusing to empty tables: set %s=%s to confirm", CONFIRMATION_VARIABLE, CONFIRMATION_VALUE)
        return 1
    with connect_database() as connection, connection.transaction():
        connection.execute(f"TRUNCATE {', '.join(PIPELINE_TABLES)}")
    log.info("emptied %s", ", ".join(PIPELINE_TABLES))
    return 0


if __name__ == "__main__":
    sys.exit(main())

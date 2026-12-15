"""Create or confirm every table the pipeline writes, from sql/NNN_*.sql in order.

Every SQL file is idempotent (CREATE ... IF NOT EXISTS), so this is safe to run
on every pipeline start; the streaming job calls apply_schema() before it
reads the feed. All files run in one transaction: either the whole schema is
in place or nothing changed.

Run on its own (same command in bash and PowerShell; Git Bash needs
MSYS_NO_PATHCONV=1 in front):
    docker compose exec spark python3 /opt/kloudkart/jobs/apply_schema.py
"""

from __future__ import annotations

import logging
from pathlib import Path

import psycopg

from database import SQL_DIR, connect_database
from settings import setup_logging

SCHEMA_FILE_PATTERN = "[0-9][0-9][0-9]_*.sql"

log = logging.getLogger("apply_schema")


def schema_files() -> list[Path]:
    """The numbered schema files, in the order they must run."""
    files = sorted(Path(SQL_DIR).glob(SCHEMA_FILE_PATTERN))
    if not files:
        raise FileNotFoundError(f"no schema files matching {SCHEMA_FILE_PATTERN} in {SQL_DIR}")
    return files


def apply_schema(connection: psycopg.Connection) -> list[str]:
    """Run every schema file in one transaction; return the file names applied."""
    applied = []
    with connection.transaction():
        for path in schema_files():
            connection.execute(path.read_text(encoding="utf-8"))
            applied.append(path.name)
    return applied


def main() -> None:
    setup_logging()
    with connect_database() as connection:
        for name in apply_schema(connection):
            log.info("applied %s", name)


if __name__ == "__main__":
    main()

"""PostgreSQL access shared by the pipeline and its maintenance scripts.

Needs only psycopg (installed in the Spark image), not Spark, so the schema,
check and reset scripts run with plain python3.
"""

from __future__ import annotations

import os

import psycopg

SQL_DIR = os.environ.get("SQL_DIR", "/opt/kloudkart/sql")
APPLICATION_NAME = "kloudkart_pipeline"


def connect_database() -> psycopg.Connection:
    """Open a PostgreSQL connection from the standard PG* environment variables.

    PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD are set by
    docker-compose.yml from .env; libpq reads them itself, so no credential
    passes through this code or its logs.
    """
    return psycopg.connect(application_name=APPLICATION_NAME)

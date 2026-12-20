"""Settings shared by every job and tool, in one place. No Spark, no credentials.

Plain-Python scripts (reconcile, measure_latency, freshness_alert, the
benchmark, the host-side load test) and the Spark jobs (through runtime.py and
feed_contract.py) all read these, so a path, a file pattern or a threshold can
never differ between them. The load test runs on the host, which does not see
.env's variables, so it reads the freshness bar from .env itself.

Paths are read from the container environment, which docker-compose.yml fills.
"""

from __future__ import annotations

import logging
import os
import re

# Container-side folders (docker-compose.yml mounts them).
LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", "/opt/kloudkart/archive")
SQL_DIR = os.environ.get("SQL_DIR", "/opt/kloudkart/sql")
# Spark's cleanSource=archive keeps a file's full path under the archive folder.
ARCHIVED_LANDING_DIR = ARCHIVE_DIR + LANDING_DIR

# The feed's files: events_<sequence>_<generator host's local wall clock>.csv. The glob skips the
# generator's hidden .partial files; the pattern is the exact name, for any
# script that must put a file name into SQL text.
FEED_FILE_GLOB = "events_*.csv"
FEED_FILE_NAME = re.compile(r"events_\d+_\d{8}T\d{6}\.csv")
# A header line is recognised by its first field, wherever it appears (F-06).
HEADER_FIRST_FIELD = "event_id"
# The line breaks Spark's text reader splits on, for plain-Python line counts.
LINE_BREAK = re.compile(r"\r\n|\r|\n")

# The brief's freshness bar: rows queryable within 30 s of their file landing.
# One name in code for it; .env and compose set it as FRESHNESS_THRESHOLD_SECONDS.
FRESHNESS_TARGET_SECONDS = float(os.environ.get("FRESHNESS_THRESHOLD_SECONDS", "30"))
# A scoreboard minute is settled 30 minutes after it ends; later events are
# late corrections, counted and reported (ADR-003).
SETTLED_AFTER_SECONDS = 30 * 60
# First lateness bucket in the profile and reconcile reports: events that land
# within 30 s of happening (normal arrival jitter). The same figure as the
# freshness bar, but its own setting, so tuning the alert does not move it.
PROMPT_ARRIVAL_SECONDS = 30.0

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def setup_logging() -> None:
    """One log format for every job, so all logs can be read and grepped alike."""
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)

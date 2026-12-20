"""Load test: drive the feed at rising rates and measure landed-to-queryable time at each step.

Runs on the host, next to the generator. The streaming job and the freshness
checker must already be running (docs/runbook.md, section 2). For each step it:
1. waits until the job has caught up: every file in the landing folder is in
   activity.file_ingestion_log, the same test the freshness checker uses;
2. runs event_generator.py at the step's rate for STEP_MINUTES;
3. samples the Spark and PostgreSQL containers' CPU and memory while the feed runs;
4. waits for the job to catch up again, and measures how long that took;
5. measures landed-to-queryable time for the files that landed during the step
   (from activity.file_ingestion_log), and counts the alert emails in Mailpit.

It stops after the first step that breaks freshness (any file over the
target, as the brief's bar is per file, or no catch-up within
CATCH_UP_TIMEOUT_SECONDS), or at which the generator cannot reach the rate
asked for: that is the generator's ceiling.

    python tools/load_test.py <run id> [first step]

Each step's result is appended to runs/<run id>/query_results/load_test_steps.jsonl
as soon as it is measured, and load_test.md is rebuilt from that file after every
step. Run again with the same run id, an interrupted test resumes with the first
step that file does not hold yet; [first step] overrides that.
One generator log per step and attempt is kept next to them.
"""

from __future__ import annotations

import calendar
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT / "jobs"))  # settings.py: shared, needs no Spark or database driver
import settings
from settings import FEED_FILE_GLOB, FEED_FILE_NAME

COHORT = "cohort_1"  # the instructor-given cohort (README, Run the feed); each step seeds its own from it

# Today's normal feed: 26.2 events/s (docs/data_findings.md, baseline run).
NORMAL_RATE = 26.2
TRIPLED_RATE = round(NORMAL_RATE * 3)  # the growth Nana expects within a year
# (rate in events/s, flash sale?). The flash-sale flag doubles the rows per file,
# as a promotion does; above tripling every step keeps it on. Past
# tripling-plus-flash-sale the rate doubles each step until something breaks,
# with one step at 2,400 to narrow the gap where a backlog first built up
# (between 1,600 and 3,200 in run_20261215T2154Z_load_test).
STEPS = [
    (NORMAL_RATE, False),
    (TRIPLED_RATE, False),
    (TRIPLED_RATE * 2, True),
    (400, True),
    (800, True),
    (1600, True),
    (2400, True),
    (3200, True),
    (6400, True),
    (12800, True),
]
STEP_MINUTES = 3  # long enough for 30+ batches at 5 s per trigger
# A step whose backlog is not cleared within 10 minutes (more than three times
# the step itself) has clearly broken freshness; waiting longer measures nothing new.
CATCH_UP_TIMEOUT_SECONDS = 600
CATCH_UP_POLL_SECONDS = 2  # one small query per poll; fine-grained enough for a seconds-scale catch-up
GENERATOR_SHORTFALL = 0.9  # achieved under 90% of asked: the generator is the limit
STATS_INTERVAL_SECONDS = 5  # docker stats itself takes about 2 s per sample
MAILPIT_TIMEOUT_SECONDS = 5
MAILPIT_PAGE_SIZE = 1000  # Mailpit returns 50 messages by default; a load test sends far fewer than 1,000
MEMORY_UNITS_IN_MIB = {"B": 1 / 1024**2, "KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0}

ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}


def env_value(name: str, default: str | None = None) -> str:
    """A non-secret setting from .env (names, ports, folders; never the password), else the compose default."""
    try:
        settings = (PROJECT / ".env").read_text(encoding="utf-8")
    except FileNotFoundError:
        raise SystemExit(".env not found: copy .env.example to .env first (README, Setup)") from None
    for line in settings.splitlines():
        if line.startswith(f"{name}="):
            return line.split("=", 1)[1].strip()
    if default is None:
        raise SystemExit(f"{name} is not set in .env")
    return default


LANDING = PROJECT / env_value("LANDING_DIR", "./landing")
# This script runs on the host, which does not see .env's variables, so it reads
# the freshness bar from .env itself, as the containers receive it.
FRESHNESS_TARGET_SECONDS = float(env_value("FRESHNESS_THRESHOLD_SECONDS", f"{settings.FRESHNESS_TARGET_SECONDS:g}"))


def psql(sql: str) -> list[list[str]]:
    result = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "db",
            "psql",
            "-U",
            env_value("POSTGRES_USER", "kloudkart"),  # compose's default
            "-d",
            env_value("POSTGRES_DB", "kloudkart"),
            "-tA",
            "-F",
            "|",
            "-v",
            "ON_ERROR_STOP=1",
        ],
        input=sql,
        capture_output=True,
        text=True,
        env=ENV,
        cwd=PROJECT,
        check=True,
    )  # SQL on stdin: no length limit
    return [line.split("|") for line in result.stdout.strip().splitlines() if line]


def files_not_stored() -> int:
    """Files in the landing folder that are not yet in the file ingestion log.

    Stored files stay in landing until the job's next batch archives them, so the
    folder is never empty: what matters is whether any file in it is still waiting.
    """
    # The same test as freshness_alert.STORED_AMONG, run through psql because the
    # host has no database driver. Names go into the SQL text, so each must be
    # exactly the generator's file-name pattern.
    names = [path.name for path in LANDING.glob(FEED_FILE_GLOB)]
    if not names:
        return 0
    unexpected = [name for name in names if not FEED_FILE_NAME.fullmatch(name)]
    if unexpected:
        sys.exit(f"unexpected file names in the landing folder: {unexpected[:3]}")
    quoted = ",".join(f"'{name}'" for name in names)
    stored = psql(f"SELECT count(*) FROM activity.file_ingestion_log WHERE source_file IN ({quoted})")[0][0]
    return len(names) - int(stored)


def wait_caught_up(timeout: float) -> float | None:
    """Seconds until no landed file is waiting to be stored, or None on timeout."""
    started = time.time()
    while time.time() - started < timeout:
        if files_not_stored() == 0:
            return time.time() - started
        time.sleep(CATCH_UP_POLL_SECONDS)
    return None


class StatsSampler(threading.Thread):
    """Samples CPU % and memory of the Spark and PostgreSQL containers."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        names = subprocess.run(
            ["docker", "compose", "ps", "--format", "{{.Service}} {{.Name}}"],
            capture_output=True,
            text=True,
            env=ENV,
            cwd=PROJECT,
            check=True,
        ).stdout
        self.names = {}  # container name -> service, for the services measured
        for line in names.splitlines():
            fields = line.split()
            if len(fields) == 2 and fields[0] in ("spark", "db"):
                service, container = fields
                self.names[container] = service
        self.samples: dict[str, list[tuple[float, float]]] = {service: [] for service in self.names.values()}
        self.stop = threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            out = subprocess.run(
                ["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}} {{.MemUsage}}", *self.names],
                check=False,
                capture_output=True,
                text=True,
                env=ENV,
            ).stdout
            for line in out.splitlines():
                name, cpu, memory = line.split(maxsplit=2)
                used = re.fullmatch(r"([\d.]+)\s*([KMG]?i?B)", memory.split("/")[0].strip())
                if cpu.startswith("--") or used is None:
                    continue  # a container that is starting or stopping reports no figures
                mib = float(used.group(1)) * MEMORY_UNITS_IN_MIB[used.group(2)]
                self.samples[self.names[name]].append((float(cpu.rstrip("%")), mib))
            self.stop.wait(STATS_INTERVAL_SECONDS)

    def summary(self, service: str) -> str:
        samples = self.samples.get(service) or [(0.0, 0.0)]
        cpu = [cpu_percent for cpu_percent, _ in samples]
        memory = max(mib for _, mib in samples)
        return f"{statistics.mean(cpu):.0f}% / {max(cpu):.0f}% / {memory:.0f} MiB"


def alerts_between(start: float, end: float) -> str:
    try:
        host = env_value("MAILPIT_HOST", "localhost")  # where compose publishes the inbox; the load test runs there
        port = env_value("MAILPIT_UI_PORT", "8025")
        mailpit_api = f"http://{host}:{port}/api/v1/messages?limit={MAILPIT_PAGE_SIZE}"
        messages = json.load(urllib.request.urlopen(mailpit_api, timeout=MAILPIT_TIMEOUT_SECONDS))["messages"]
    except OSError:
        return "Mailpit unreachable"
    sent = []  # (sent at, "[FIRING]" or "[CLEARED]" ...) for the emails inside the step
    for message in messages:
        sent_at = calendar.timegm(time.strptime(message["Created"][:19], "%Y-%m-%dT%H:%M:%S"))
        if start <= sent_at <= end:
            sent.append((sent_at, message["Subject"].split("]")[0] + "]"))
    return ", ".join(kind for _, kind in sorted(sent)) if sent else "none"


def measure(start: float, end: float) -> dict:
    """Latency of the files that landed in [start, end): measure_latency.SUMMARY's figures, through psql."""
    # Written out again because the host has no database driver to run SUMMARY with.
    row = psql(f"""
        WITH files AS (
            SELECT batch_id, data_rows, extract(epoch FROM committed_at - landed_at) AS latency_s
            FROM activity.file_ingestion_log
            WHERE landed_at >= to_timestamp({start}) AND landed_at < to_timestamp({end})
        )
        SELECT count(*), coalesce(sum(data_rows), 0),
               round(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_s)::numeric, 2),
               round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s)::numeric, 2),
               round(max(latency_s)::numeric, 2),
               count(*) FILTER (WHERE latency_s > {FRESHNESS_TARGET_SECONDS}),
               count(DISTINCT batch_id)
        FROM files""")[0]
    keys = ["files", "rows", "p50", "p95", "worst", "over_target", "batches"]
    return {key: (float(value) if value else 0.0) for key, value in zip(keys, row)}


def run_step(index: int, rate: float, flash: bool, out_dir: Path) -> dict:
    # A seed of its own for every step and attempt: new events, not re-sent ones.
    cohort = f"{COHORT}-load-{index}-{int(time.time())}"
    command = [
        sys.executable,
        str(PROJECT / "event_generator.py"),
        "--cohort",
        cohort,
        "--out",
        str(LANDING),
        "--rate",
        f"{rate:g}",
        "--minutes",
        str(STEP_MINUTES),
    ] + (["--flash-sale"] if flash else [])
    sampler = StatsSampler()
    sampler.start()
    start = time.time()
    log_path = out_dir / f"step_{index}_{cohort}_generator.log"
    with log_path.open("w", encoding="utf-8") as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, cwd=PROJECT, check=True)
    end = time.time()
    sampler.stop.set()
    sampler.join()
    catch_up = wait_caught_up(CATCH_UP_TIMEOUT_SECONDS)
    achieved_line = re.search(r"achieved ([\d,]+) events/s", log_path.read_text(encoding="utf-8"))
    if achieved_line is None:
        raise SystemExit(f"step {index}: the generator did not report its achieved rate; see {log_path}")
    achieved = float(achieved_line.group(1).replace(",", ""))
    result = measure(start, end)
    result.update(
        index=index,
        rate=rate,
        flash=flash,
        cohort=cohort,
        achieved=achieved,
        catch_up=catch_up,
        spark=sampler.summary("spark"),
        db=sampler.summary("db"),
        alerts=alerts_between(start, time.time()),
        start=time.strftime("%H:%M:%S", time.gmtime(start)),
        end=time.strftime("%H:%M:%S", time.gmtime(end)),
    )
    return result


def check_ready() -> None:
    """Exit unless the landing folder exists, the streaming job is running and no landed file is waiting."""
    if not LANDING.is_dir():
        sys.exit(f"LANDING_DIR is not a folder on this machine: {LANDING} (the load test needs the host folder)")
    # pgrep exits 1 when no process matches: that is the answer, not an error.
    running = subprocess.run(
        ["docker", "compose", "exec", "-T", "spark", "pgrep", "-f", "stream_job.py"],
        check=False,
        capture_output=True,
        env=ENV,
        cwd=PROJECT,
    )
    if running.returncode != 0:
        sys.exit("the streaming job is not running: start it first (docs/runbook.md, section 2)")
    if wait_caught_up(CATCH_UP_TIMEOUT_SECONDS) is None:
        sys.exit("files are still waiting in the landing folder: let the job catch up first")


def write_report(run_id: str, results_path: Path) -> str:
    results = [json.loads(line) for line in results_path.read_text(encoding="utf-8").splitlines() if line]
    lines = [
        f"# Load test {run_id}",
        "",
        (
            f"Each step: {STEP_MINUTES} min of feed at the rate asked, then wait until no landed file is "
            f"waiting to be stored (catch-up: seconds after the feed stopped). Latency covers the files that "
            f"landed during the step. Container CPU while the feed ran: mean / peak (100% = one CPU; Spark is "
            f"limited to {env_value('SPARK_CPUS', '2')} CPUs), and peak memory."
        ),
        "",
        (
            "| step | UTC | asked events/s | flash sale | achieved events/s | files | rows | batches | "
            f"p50 s | p95 s | worst s | files over {FRESHNESS_TARGET_SECONDS:g} s | catch-up after step s | "
            "Spark CPU / mem | PostgreSQL CPU / mem | alert emails |"
        ),
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for step in results:
        catch_up = f"not within {CATCH_UP_TIMEOUT_SECONDS}" if step["catch_up"] is None else f"{step['catch_up']:.0f}"
        lines.append(
            f"| {step['index']} | {step['start']}–{step['end']} | {step['rate']:g} | "
            f"{'yes' if step['flash'] else 'no'} | {step['achieved']:g} | {step['files']:.0f} | "
            f"{step['rows']:.0f} | {step['batches']:.0f} | {step['p50']:g} | "
            f"{step['p95']:g} | {step['worst']:g} | {step['over_target']:.0f} | "
            f"{catch_up} | "
            f"{step['spark']} | {step['db']} | {step['alerts']} |"
        )
    report = "\n".join(lines) + "\n"
    (results_path.parent / "load_test.md").write_text(report, encoding="utf-8")
    return report


def next_unfinished_step(results_path: Path) -> int:
    """The step after the last one recorded, so a re-run resumes instead of repeating steps."""
    if not results_path.exists():
        return 1
    lines = results_path.read_text(encoding="utf-8").splitlines()
    return max((json.loads(line)["index"] for line in lines if line), default=0) + 1


def main() -> None:
    if len(sys.argv) not in (2, 3):
        sys.exit("usage: python tools/load_test.py <run id> [first step]")
    run_id = sys.argv[1]
    out_dir = PROJECT / "runs" / run_id
    results_path = out_dir / "query_results" / "load_test_steps.jsonl"
    first_step = int(sys.argv[2]) if len(sys.argv) == 3 else next_unfinished_step(results_path)
    results_path.parent.mkdir(parents=True, exist_ok=True)
    check_ready()

    for index, (rate, flash) in enumerate(STEPS, 1):
        if index < first_step:
            continue
        print(
            f"step {index}: {rate:g} events/s{' with flash sale' if flash else ''} for {STEP_MINUTES} min", flush=True
        )
        result = run_step(index, rate, flash, out_dir)
        with results_path.open("a", encoding="utf-8") as results_file:
            results_file.write(json.dumps(result) + "\n")
        print(write_report(run_id, results_path), flush=True)
        if result["files"] == 0 and result["achieved"] > 0:
            sys.exit(f"step {index}: the generator wrote files but none was logged; is the job reading {LANDING}?")
        if result["catch_up"] is None or result["over_target"] > 0:
            print("stopping: freshness broke at this step", flush=True)
            break
        if result["achieved"] < GENERATOR_SHORTFALL * rate:
            print("stopping: the generator could not reach the rate asked for", flush=True)
            break


if __name__ == "__main__":
    main()

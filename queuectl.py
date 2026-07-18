#!/usr/bin/env python3
import json
import sqlite3
import subprocess
import time
import threading
import argparse
import sys
import os
import signal
import logging
from datetime import datetime, timezone
from enum import Enum
from typing import Dict, List, Optional, Any

LOG_FILE = "queuectl.log"

_fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
_sh = logging.StreamHandler(sys.stdout)
try:
    sys.stdout.reconfigure(encoding="utf-8")
except AttributeError:
    pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[_fh, _sh],
)
logger = logging.getLogger(__name__)


class JobState(Enum):
    PENDING    = "pending"
    PROCESSING = "processing"
    COMPLETED  = "completed"
    FAILED     = "failed"
    DEAD       = "dead"


class Job:
    def __init__(self, job_id: str, command: str, max_retries: int = 3,
                 priority: int = 0, timeout: int = 300, run_at: Optional[str] = None):
        self.id          = job_id
        self.command     = command
        self.state       = JobState.PENDING.value
        self.attempts    = 0
        self.max_retries = max_retries
        self.priority    = priority
        self.timeout     = timeout
        self.run_at      = run_at
        now = datetime.now(timezone.utc).isoformat()
        self.created_at  = now
        self.updated_at  = now
        self.output      = ""
        self.error       = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id, "command": self.command, "state": self.state,
            "attempts": self.attempts, "max_retries": self.max_retries,
            "priority": self.priority, "timeout": self.timeout, "run_at": self.run_at,
            "created_at": self.created_at, "updated_at": self.updated_at,
            "output": self.output, "error": self.error,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Job":
        job = cls(data["id"], data["command"], data.get("max_retries", 3),
                  data.get("priority", 0), data.get("timeout", 300), data.get("run_at"))
        job.state      = data["state"]
        job.attempts   = data["attempts"]
        job.created_at = data["created_at"]
        job.updated_at = data["updated_at"]
        job.output     = data.get("output", "")
        job.error      = data.get("error", "")
        return job


class Config:
    DEFAULTS: Dict[str, Any] = {
        "max_retries": 3,
        "backoff_base": 2,
        "db_path": "queuectl.db",
        "job_timeout": 300,
    }

    def __init__(self, config_file: str = "queuectl_config.json"):
        self.config_file = config_file
        if os.path.exists(config_file):
            with open(config_file, encoding="utf-8") as f:
                self.config: Dict[str, Any] = {**self.DEFAULTS, **json.load(f)}
        else:
            self.config = self.DEFAULTS.copy()

    def get(self, key: str, default=None):
        return self.config.get(key, default)

    def set(self, key: str, value: Any):
        self.config[key] = value
        with open(self.config_file, "w", encoding="utf-8") as f:
            json.dump(self.config, f, indent=2)


class JobQueue:
    def __init__(self, config: Config):
        self.config           = config
        self.db_path: str     = config.get("db_path")
        self._shutdown_event  = threading.Event()
        self._worker_threads: List[threading.Thread] = []
        self._workers_running = False
        self._active_workers  = 0
        self._counter_lock    = threading.Lock()
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id          TEXT PRIMARY KEY,
                    command     TEXT NOT NULL,
                    state       TEXT NOT NULL,
                    attempts    INTEGER DEFAULT 0,
                    max_retries INTEGER DEFAULT 3,
                    priority    INTEGER DEFAULT 0,
                    timeout     INTEGER DEFAULT 300,
                    run_at      TEXT,
                    created_at  TEXT NOT NULL,
                    updated_at  TEXT NOT NULL,
                    output      TEXT DEFAULT '',
                    error       TEXT DEFAULT ''
                )
            """)
            for col, defn in [("priority", "INTEGER DEFAULT 0"),
                               ("timeout",  "INTEGER DEFAULT 300"),
                               ("run_at",   "TEXT")]:
                try:
                    conn.execute(f"ALTER TABLE jobs ADD COLUMN {col} {defn}")
                except sqlite3.OperationalError:
                    pass

    @staticmethod
    def _row_to_job(row) -> Job:
        return Job.from_dict({
            "id": row[0], "command": row[1], "state": row[2],
            "attempts": row[3], "max_retries": row[4],
            "priority": row[5], "timeout": row[6], "run_at": row[7],
            "created_at": row[8], "updated_at": row[9],
            "output": row[10], "error": row[11],
        })

    def enqueue(self, job: Job) -> bool:
        try:
            d = job.to_dict()
            with sqlite3.connect(self.db_path) as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO jobs VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (d["id"], d["command"], d["state"], d["attempts"], d["max_retries"],
                     d["priority"], d["timeout"], d["run_at"],
                     d["created_at"], d["updated_at"], d["output"], d["error"]),
                )
            logger.info(f"enqueued '{job.id}'")
            return True
        except Exception as e:
            logger.error(f"failed to enqueue '{job.id}': {e}")
            return False

    def update_job(self, job: Job):
        job.updated_at = datetime.now(timezone.utc).isoformat()
        d = job.to_dict()
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE jobs SET command=?,state=?,attempts=?,max_retries=?,
                   priority=?,timeout=?,run_at=?,updated_at=?,output=?,error=?
                   WHERE id=?""",
                (d["command"], d["state"], d["attempts"], d["max_retries"],
                 d["priority"], d["timeout"], d["run_at"],
                 d["updated_at"], d["output"], d["error"], d["id"]),
            )

    def get_job_by_id(self, job_id: str) -> Optional[Job]:
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return self._row_to_job(row) if row else None

    def list_jobs(self, state: Optional[str] = None) -> List[Job]:
        with sqlite3.connect(self.db_path) as conn:
            if state:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE state=? ORDER BY priority DESC, created_at",
                    (state,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM jobs ORDER BY priority DESC, created_at"
                ).fetchall()
        return [self._row_to_job(r) for r in rows]

    def get_status(self) -> Dict[str, int]:
        with sqlite3.connect(self.db_path) as conn:
            counts = {
                s.value: conn.execute(
                    "SELECT COUNT(*) FROM jobs WHERE state=?", (s.value,)
                ).fetchone()[0]
                for s in JobState
            }
        with self._counter_lock:
            counts["active_workers"] = self._active_workers
        return counts

    def get_dlq_jobs(self) -> List[Job]:
        return self.list_jobs(JobState.DEAD.value)

    def retry_dlq_job(self, job_id: str) -> bool:
        job = self.get_job_by_id(job_id)
        if not job or job.state != JobState.DEAD.value:
            return False
        job.state    = JobState.PENDING.value
        job.attempts = 0
        job.error    = ""
        self.update_job(job)
        logger.info(f"'{job_id}' moved from DLQ back to pending")
        return True

    def get_next_pending_job(self) -> Optional[Job]:
        now_iso = datetime.now(timezone.utc).isoformat()
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute("BEGIN EXCLUSIVE")
            row = conn.execute(
                """SELECT * FROM jobs
                   WHERE state=? AND (run_at IS NULL OR run_at <= ?)
                   ORDER BY priority DESC, created_at LIMIT 1""",
                (JobState.PENDING.value, now_iso),
            ).fetchone()
            if row:
                job = self._row_to_job(row)
                job.state      = JobState.PROCESSING.value
                job.updated_at = datetime.now(timezone.utc).isoformat()
                conn.execute("UPDATE jobs SET state=?,updated_at=? WHERE id=?",
                             (job.state, job.updated_at, job.id))
                conn.commit()
                return job
            conn.commit()
            return None
        except Exception as e:
            conn.rollback()
            logger.error(f"error fetching next job: {e}")
            return None
        finally:
            conn.close()

    def execute_job(self, job: Job) -> bool:
        timeout = job.timeout or self.config.get("job_timeout", 300)
        logger.info(f"running '{job.id}': {job.command}")
        try:
            result = subprocess.run(
                job.command, shell=True, capture_output=True, text=True, timeout=timeout
            )
            job.output = result.stdout.strip()
            job.error  = result.stderr.strip()
            if result.returncode == 0:
                job.state = JobState.COMPLETED.value
                logger.info(f"'{job.id}' done. output={job.output[:80]}")
                return True
            job.state = JobState.FAILED.value
            logger.warning(f"'{job.id}' failed (exit {result.returncode})")
            return False
        except subprocess.TimeoutExpired:
            job.error = f"timed out after {timeout}s"
            job.state = JobState.FAILED.value
            return False
        except Exception as e:
            job.error = str(e)
            job.state = JobState.FAILED.value
            return False

    def retry_job(self, job: Job):
        job.attempts += 1
        if job.attempts >= job.max_retries:
            job.state = JobState.DEAD.value
            self.update_job(job)
            logger.info(f"'{job.id}' -> DLQ after {job.attempts} attempts")
        else:
            delay = self.config.get("backoff_base", 2) ** job.attempts
            job.state = JobState.FAILED.value
            self.update_job(job)
            logger.info(f"'{job.id}' retry in {delay}s ({job.attempts}/{job.max_retries})")

            def _reschedule():
                time.sleep(delay)
                fresh = self.get_job_by_id(job.id)
                if fresh and fresh.state == JobState.FAILED.value:
                    fresh.state = JobState.PENDING.value
                    self.update_job(fresh)

            threading.Thread(target=_reschedule, daemon=True).start()

    def _worker(self, worker_id: int):
        logger.info(f"worker-{worker_id} started")
        with self._counter_lock:
            self._active_workers += 1
        try:
            while not self._shutdown_event.is_set():
                job = self.get_next_pending_job()
                if job:
                    if self.execute_job(job):
                        self.update_job(job)
                    else:
                        self.retry_job(job)
                else:
                    time.sleep(1)
        finally:
            with self._counter_lock:
                self._active_workers -= 1
            logger.info(f"worker-{worker_id} stopped")

    def start_workers(self, count: int):
        if self._workers_running:
            print("Workers already running.")
            return
        self._workers_running = True
        self._shutdown_event.clear()
        for i in range(count):
            t = threading.Thread(target=self._worker, args=(i + 1,), daemon=True)
            t.start()
            self._worker_threads.append(t)
        print(f"Started {count} worker(s). Logs -> {LOG_FILE}. Ctrl+C to stop.")

        def _sig(sig, frame):
            print("\nShutting down...")
            self.stop_workers()
            sys.exit(0)

        signal.signal(signal.SIGINT, _sig)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _sig)
        try:
            while self._workers_running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop_workers()

    def stop_workers(self):
        if not self._workers_running:
            print("No workers running.")
            return
        print("Stopping workers...")
        self._shutdown_event.set()
        self._workers_running = False
        for t in self._worker_threads:
            t.join(timeout=10)
        self._worker_threads.clear()
        print("Done.")


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="queuectl",
                                description="queuectl - background job queue")
    sub = p.add_subparsers(dest="command", metavar="<command>")

    eq = sub.add_parser("enqueue", help="Add a job to the queue")
    eq.add_argument("job_json", help='e.g. \'{"id":"j1","command":"echo hi"}\'')

    wp = sub.add_parser("worker", help="Manage workers")
    ws = wp.add_subparsers(dest="worker_action", metavar="<action>")
    sp = ws.add_parser("start", help="Start workers")
    sp.add_argument("--count", type=int, default=1, metavar="N")
    ws.add_parser("stop", help="Stop workers gracefully")

    sub.add_parser("status", help="Show queue status")

    lp = sub.add_parser("list", help="List jobs")
    lp.add_argument("--state", metavar="STATE",
                    choices=["pending", "processing", "completed", "failed", "dead"])

    dp = sub.add_parser("dlq", help="Dead Letter Queue")
    ds = dp.add_subparsers(dest="dlq_action", metavar="<action>")
    ds.add_parser("list", help="List DLQ jobs")
    rp = ds.add_parser("retry", help="Retry a DLQ job")
    rp.add_argument("job_id")

    cp = sub.add_parser("config", help="Manage config")
    cs = cp.add_subparsers(dest="config_action", metavar="<action>")
    cs.add_parser("show", help="Show config")
    setp = cs.add_parser("set", help="Set a config value")
    setp.add_argument("key")
    setp.add_argument("value")

    return p


def main():
    parser = _build_parser()
    args   = parser.parse_args()
    if not args.command:
        parser.print_help()
        return

    config = Config()
    queue  = JobQueue(config)

    try:
        if args.command == "enqueue":
            try:
                data = json.loads(args.job_json)
            except json.JSONDecodeError:
                print("Error: invalid JSON.")
                return
            if "id" not in data or "command" not in data:
                print("Error: need 'id' and 'command' fields.")
                return
            job = Job(data["id"], data["command"],
                      max_retries=data.get("max_retries", config.get("max_retries")),
                      priority=data.get("priority", 0),
                      timeout=data.get("timeout", config.get("job_timeout", 300)),
                      run_at=data.get("run_at"))
            if queue.enqueue(job):
                print(f"Job '{job.id}' enqueued.")
            else:
                print(f"Failed to enqueue '{job.id}'.")

        elif args.command == "worker":
            if args.worker_action == "start":
                queue.start_workers(args.count)
            elif args.worker_action == "stop":
                queue.stop_workers()
            else:
                parser.parse_args(["worker", "--help"])

        elif args.command == "status":
            s = queue.get_status()
            print("Queue Status")
            print("-" * 22)
            for state in JobState:
                print(f"  {state.value.capitalize():<12} {s[state.value]}")
            print(f"  {'Total':<12} {sum(s[st.value] for st in JobState)}")
            print(f"  {'Workers':<12} {s['active_workers']} active")

        elif args.command == "list":
            jobs = queue.list_jobs(args.state)
            if not jobs:
                print("No jobs found.")
                return
            print(f"Jobs ({len(jobs)}) - {args.state or 'all'}")
            print("-" * 80)
            print(f"  {'ID':<20} {'Command':<26} {'State':<12} {'Att':>4}  {'Created'}")
            print("-" * 80)
            for j in jobs:
                cmd = (j.command[:23] + "...") if len(j.command) > 26 else j.command
                ts  = j.created_at[:19].replace("T", " ")
                print(f"  {j.id:<20} {cmd:<26} {j.state:<12} {j.attempts:>4}  {ts}")

        elif args.command == "dlq":
            if args.dlq_action == "list":
                jobs = queue.get_dlq_jobs()
                if not jobs:
                    print("DLQ is empty.")
                    return
                print(f"Dead Letter Queue ({len(jobs)} jobs)")
                print("-" * 80)
                print(f"  {'ID':<20} {'Command':<26} {'Att':>4}  {'Error'}")
                print("-" * 80)
                for j in jobs:
                    cmd = (j.command[:23] + "...") if len(j.command) > 26 else j.command
                    err = (j.error[:26]   + "...") if len(j.error)   > 28 else j.error
                    print(f"  {j.id:<20} {cmd:<26} {j.attempts:>4}  {err}")
            elif args.dlq_action == "retry":
                if queue.retry_dlq_job(args.job_id):
                    print(f"'{args.job_id}' moved back to pending.")
                else:
                    print(f"'{args.job_id}' not found in DLQ.")
            else:
                parser.parse_args(["dlq", "--help"])

        elif args.command == "config":
            if args.config_action == "show":
                print("Config")
                print("-" * 22)
                for k, v in config.config.items():
                    print(f"  {k}: {v}")
            elif args.config_action == "set":
                val: Any = args.value
                if val.lstrip("-").isdigit():
                    val = int(val)
                elif val.lower() in ("true", "false"):
                    val = val.lower() == "true"
                config.set(args.key, val)
                print(f"{args.key} = {val}")
            else:
                parser.parse_args(["config", "--help"])

    except KeyboardInterrupt:
        print("\nCancelled.")
    except Exception as e:
        logger.exception(e)
        print(f"Error: {e}")


if __name__ == "__main__":
    main()

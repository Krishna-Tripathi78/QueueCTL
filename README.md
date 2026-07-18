# queuectl

A CLI tool for running background jobs with automatic retries, a dead letter queue, and SQLite-backed persistence. Built in Python with no external dependencies.

---

## Setup

Python 3.7+ required. No pip installs needed.

```bash
git clone <your-repo-url>
cd queuectl
python queuectl.py --help
```

On Linux/macOS:
```bash
chmod +x queuectl.py
```

---

## CLI Usage

### Enqueue a job

```bash
python queuectl.py enqueue '{"id":"job1","command":"echo hello"}'
```

Optional fields:
- `max_retries` — how many times to retry before DLQ (default: 3)
- `priority` — higher number = picked first (default: 0)
- `timeout` — seconds before the job is killed (default: 300)
- `run_at` — ISO timestamp, job won't run until then

```bash
python queuectl.py enqueue '{"id":"job2","command":"sleep 5","max_retries":5}'
python queuectl.py enqueue '{"id":"job3","command":"echo urgent","priority":10}'
python queuectl.py enqueue '{"id":"job4","command":"echo later","run_at":"2025-12-01T10:00:00+00:00"}'
```

### Start workers

```bash
python queuectl.py worker start --count 3
```

Workers run in the foreground. Press Ctrl+C to stop them gracefully — they finish whatever job they're on before exiting.

### Queue status

```bash
python queuectl.py status
```

```
Queue Status
----------------------
  Pending      3
  Processing   1
  Completed    12
  Failed       0
  Dead         1
  Total        17
  Workers      3 active
```

### List jobs

```bash
python queuectl.py list
python queuectl.py list --state pending
python queuectl.py list --state completed
```

### Dead Letter Queue

Jobs that fail more than `max_retries` times end up here.

```bash
python queuectl.py dlq list
python queuectl.py dlq retry job3
```

### Config

```bash
python queuectl.py config show
python queuectl.py config set max_retries 5
python queuectl.py config set backoff_base 3
python queuectl.py config set job_timeout 60
```

---

## How it works

### Job states

```
pending -> processing -> completed
                |
              failed -> (retry after delay) -> pending
                |
           (max retries hit)
                |
              dead  <-- DLQ
                |
           dlq retry
                |
             pending
```

### Retry / backoff

Each failure increments `attempts`. The delay before the next try is:

```
delay = backoff_base ^ attempts   (seconds)
```

With the default `backoff_base=2`: 2s, 4s, 8s, then DLQ.

### Worker concurrency

Workers use `BEGIN EXCLUSIVE` SQLite transactions when picking up jobs, so two workers can never grab the same job. Each worker runs in its own thread and shares state only through the database.

### Persistence

Everything is stored in `queuectl.db` (SQLite). If you kill the process and restart, all jobs are still there and workers pick up where they left off. Config is stored in `queuectl_config.json`.

### Bonus features

- **Priority** — jobs with higher `priority` values are picked before lower ones
- **Scheduled jobs** — set `run_at` to an ISO timestamp and the job won't run until that time
- **Per-job timeout** — set `timeout` in the job JSON to override the global default
- **Log file** — all worker activity is written to `queuectl.log`

---

## Running tests

```bash
python test_queuectl.py
```

Covers all five required scenarios:
1. Basic job completes and output is captured
2. Failed job retries with backoff and moves to DLQ
3. Multiple workers process jobs without overlap
4. Invalid commands fail without crashing
5. Jobs survive a process restart

Plus bonus checks for priority, run_at, config persistence, and DLQ retry.

---

## Design decisions

- **SQLite over Redis** — zero dependencies, good enough for single-machine use, ACID transactions handle the locking
- **Threads over processes** — lower overhead; the GIL doesn't matter here since workers spend most of their time waiting on subprocesses
- **Polling at 1s** — simple and predictable; a condition variable would be faster but adds complexity for minimal gain
- **shell=True in subprocess** — necessary because jobs are arbitrary shell commands, not just executables with arguments
- **Failed state during backoff** — when a job is waiting to retry, it's marked `failed` in the DB rather than `pending`, so `status` always reflects reality

---

## Files

| File | Purpose |
|---|---|
| `queuectl.py` | Main application |
| `test_queuectl.py` | Test suite |
| `queuectl.db` | SQLite database (created at runtime) |
| `queuectl_config.json` | Config file (created at runtime) |
| `queuectl.log` | Log file (created at runtime) |

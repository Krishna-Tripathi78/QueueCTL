#!/usr/bin/env python3
import os, sys, time, threading

for f in ("queuectl.db", "queuectl_config.json", "queuectl.log"):
    if os.path.exists(f):
        try: os.remove(f)
        except: pass

from queuectl import JobQueue, Config, Job, JobState

config = Config()
queue  = JobQueue(config)
passed = 0
failed = 0

def check(label, condition):
    global passed, failed
    if condition:
        print("  PASS  " + label)
        passed += 1
    else:
        print("  FAIL  " + label)
        failed += 1


print("\n[1] basic job completes")
j = Job("s1", "echo hello")
queue.enqueue(j)
job = queue.get_next_pending_job()
check("state is processing after pickup", job is not None and job.state == "processing")
ok = queue.execute_job(job)
queue.update_job(job)
check("execute returns True",  ok)
check("state is completed",    queue.get_job_by_id("s1").state == "completed")
check("output captured",       "hello" in queue.get_job_by_id("s1").output)


print("\n[2] failed job retries then goes to DLQ")
j2 = Job("s2", "nonexistent_cmd_xyz", max_retries=2)
queue.enqueue(j2)
for _ in range(10):
    job = queue.get_next_pending_job()
    if job is None:
        time.sleep(0.3)
        continue
    if job.id != "s2":
        queue.update_job(job)
        continue
    queue.execute_job(job)
    queue.retry_job(job)
    if job.state == "dead":
        break
    job.state = "pending"
    queue.update_job(job)
final = queue.get_job_by_id("s2")
check("job is dead",             final.state == "dead")
check("attempts hit max",        final.attempts == j2.max_retries)
check("error message recorded",  final.error != "")


print("\n[3] multiple workers, no duplicate processing")
for i in range(5):
    queue.enqueue(Job("s3_" + str(i), "echo parallel"))
seen = []
lock = threading.Lock()

def run_worker():
    for _ in range(10):
        job = queue.get_next_pending_job()
        if job:
            with lock:
                seen.append(job.id)
            queue.execute_job(job)
            queue.update_job(job)
        time.sleep(0.01)

threads = [threading.Thread(target=run_worker) for _ in range(3)]
for t in threads: t.start()
for t in threads: t.join()
check("all 5 jobs ran",    len(seen) == 5)
check("no job ran twice",  len(seen) == len(set(seen)))


print("\n[4] invalid command fails gracefully")
j4 = Job("s4", "this_command_does_not_exist_anywhere")
queue.enqueue(j4)
job = queue.get_next_pending_job()
ok = queue.execute_job(job)
queue.update_job(job)
check("returns False",         not ok)
check("state is failed/dead",  job.state in ("failed", "dead"))
check("error is set",          job.error != "" or job.output != "")
check("no crash",              True)


print("\n[5] jobs survive restart")
j5 = Job("s5", "echo persist")
queue.enqueue(j5)
q2 = JobQueue(Config())
r = q2.get_job_by_id("s5")
check("job still in db",    r is not None)
check("state is pending",   r is not None and r.state == "pending")
check("command unchanged",  r is not None and r.command == "echo persist")


print("\n[B] priority")
queue.enqueue(Job("lo", "echo lo", priority=0))
queue.enqueue(Job("hi", "echo hi", priority=10))
first = queue.get_next_pending_job()
check("high priority picked first", first is not None and first.id == "hi")
nxt = queue.get_next_pending_job()
if nxt: queue.update_job(nxt)


print("\n[B] run_at scheduling")
from datetime import datetime, timezone, timedelta
future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
queue.enqueue(Job("future", "echo future", run_at=future))
picked = queue.get_next_pending_job()
check("future job not picked early", picked is None or picked.id != "future")


print("\n[B] config saves to disk")
config.set("max_retries", 7)
check("value persists", Config().get("max_retries") == 7)


print("\n[B] DLQ retry")
assert queue.retry_dlq_job("s2")
check("back to pending",  queue.get_job_by_id("s2").state == "pending")
check("attempts reset",   queue.get_job_by_id("s2").attempts == 0)


print("\n" + "=" * 36)
print(f"  {passed} passed, {failed} failed")
if failed:
    sys.exit(1)
print("  all good.")

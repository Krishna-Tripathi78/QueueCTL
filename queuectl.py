#!/usr/bin/env python3
"""
QueueCTL - A CLI-based background job queue system
Student implementation for internship assignment
"""
import json
import sqlite3
import subprocess
import time
import threading
import argparse
import sys
import os
from datetime import datetime, timezone
from enum import Enum
import signal
import logging
from typing import Dict, List, Optional, Any

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class JobState(Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD = "dead"

class Job:
    def __init__(self, job_id: str, command: str, max_retries: int = 3):
        self.id = job_id
        self.command = command
        self.state = JobState.PENDING.value
        self.attempts = 0
        self.max_retries = max_retries
        self.created_at = datetime.now(timezone.utc).isoformat()
        self.updated_at = self.created_at
        self.output = ""
        self.error = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "command": self.command,
            "state": self.state,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "output": self.output,
            "error": self.error
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'Job':
        job = cls(data["id"], data["command"], data.get("max_retries", 3))
        job.state = data["state"]
        job.attempts = data["attempts"]
        job.created_at = data["created_at"]
        job.updated_at = data["updated_at"]
        job.output = data.get("output", "")
        job.error = data.get("error", "")
        return job

class Config:
    def __init__(self, config_file: str = "queuectl_config.json"):
        self.config_file = config_file
        self.default_config = {
            "max_retries": 3,
            "backoff_base": 2,
            "db_path": "queuectl.db"
        }
        self.load_config()

    def load_config(self):
        if os.path.exists(self.config_file):
            with open(self.config_file, 'r') as f:
                self.config = {**self.default_config, **json.load(f)}
        else:
            self.config = self.default_config.copy()

    def save_config(self):
        with open(self.config_file, 'w') as f:
            json.dump(self.config, f, indent=2)

    def get(self, key: str, default=None):
        return self.config.get(key, default)

    def set(self, key: str, value: Any):
        self.config[key] = value
        self.save_config()

class JobQueue:
    def __init__(self, config: Config):
        self.config = config
        self.db_path = config.get("db_path")
        self.init_db()
        self._workers_running = False
        self._worker_threads = []
        self._shutdown_event = threading.Event()

    def init_db(self):
        """Initialize SQLite database for persistent job storage"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                command TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER DEFAULT 0,
                max_retries INTEGER DEFAULT 3,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                output TEXT DEFAULT '',
                error TEXT DEFAULT ''
            )
        ''')
        
        conn.commit()
        conn.close()

    def enqueue(self, job: Job) -> bool:
        """Add a job to the queue"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            job_data = job.to_dict()
            cursor.execute('''
                INSERT OR REPLACE INTO jobs 
                (id, command, state, attempts, max_retries, created_at, updated_at, output, error)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                job_data["id"], job_data["command"], job_data["state"],
                job_data["attempts"], job_data["max_retries"], job_data["created_at"],
                job_data["updated_at"], job_data["output"], job_data["error"]
            ))
            
            conn.commit()
            conn.close()
            logger.info(f"Job {job.id} enqueued successfully")
            return True
        except Exception as e:
            logger.error(f"Failed to enqueue job {job.id}: {e}")
            return False

    def get_job_by_id(self, job_id: str) -> Optional[Job]:
        """Get a specific job by ID"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('SELECT * FROM jobs WHERE id = ?', (job_id,))
        row = cursor.fetchone()
        conn.close()
        
        if row:
            job_dict = {
                "id": row[0], "command": row[1], "state": row[2],
                "attempts": row[3], "max_retries": row[4], "created_at": row[5],
                "updated_at": row[6], "output": row[7], "error": row[8]
            }
            return Job.from_dict(job_dict)
        return None

    def list_jobs(self, state: Optional[str] = None) -> List[Job]:
        """List all jobs or jobs in a specific state"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        if state:
            cursor.execute('SELECT * FROM jobs WHERE state = ? ORDER BY created_at', (state,))
        else:
            cursor.execute('SELECT * FROM jobs ORDER BY created_at')
        
        rows = cursor.fetchall()
        conn.close()
        
        jobs = []
        for row in rows:
            job_dict = {
                "id": row[0], "command": row[1], "state": row[2],
                "attempts": row[3], "max_retries": row[4], "created_at": row[5],
                "updated_at": row[6], "output": row[7], "error": row[8]
            }
            jobs.append(Job.from_dict(job_dict))
        
        return jobs

    def update_job(self, job: Job):
        """Update job in database"""
        job.updated_at = datetime.now(timezone.utc).isoformat()
        
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        job_data = job.to_dict()
        cursor.execute('''
            UPDATE jobs SET command=?, state=?, attempts=?, max_retries=?, 
            updated_at=?, output=?, error=? WHERE id=?
        ''', (
            job_data["command"], job_data["state"], job_data["attempts"],
            job_data["max_retries"], job_data["updated_at"], job_data["output"],
            job_data["error"], job_data["id"]
        ))
        
        conn.commit()
        conn.close()

    def get_next_pending_job(self) -> Optional[Job]:
        """Get next pending job and mark it as processing (with locking)"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Use transaction for atomic operation
        cursor.execute('BEGIN EXCLUSIVE')
        
        try:
            cursor.execute('''
                SELECT * FROM jobs WHERE state = ? 
                ORDER BY created_at LIMIT 1
            ''', (JobState.PENDING.value,))
            
            row = cursor.fetchone()
            
            if row:
                job_dict = {
                    "id": row[0], "command": row[1], "state": row[2],
                    "attempts": row[3], "max_retries": row[4], "created_at": row[5],
                    "updated_at": row[6], "output": row[7], "error": row[8]
                }
                job = Job.from_dict(job_dict)
                
                # Mark as processing
                job.state = JobState.PROCESSING.value
                job.updated_at = datetime.now(timezone.utc).isoformat()
                
                cursor.execute('''
                    UPDATE jobs SET state=?, updated_at=? WHERE id=?
                ''', (job.state, job.updated_at, job.id))
                
                conn.commit()
                return job
            
            conn.commit()
            return None
            
        except Exception as e:
            conn.rollback()
            logger.error(f"Error getting next job: {e}")
            return None
        finally:
            conn.close()

    def execute_job(self, job: Job) -> bool:
        """Execute a job command"""
        logger.info(f"Executing job {job.id}: {job.command}")
        
        try:
            # Execute the command
            result = subprocess.run(
                job.command, 
                shell=True, 
                capture_output=True, 
                text=True, 
                timeout=300  # 5 minute timeout
            )
            
            job.output = result.stdout
            job.error = result.stderr
            
            if result.returncode == 0:
                job.state = JobState.COMPLETED.value
                logger.info(f"Job {job.id} completed successfully")
                return True
            else:
                job.state = JobState.FAILED.value
                logger.warning(f"Job {job.id} failed with return code {result.returncode}")
                return False
                
        except subprocess.TimeoutExpired:
            job.error = "Command timed out after 300 seconds"
            job.state = JobState.FAILED.value
            logger.warning(f"Job {job.id} timed out")
            return False
        except Exception as e:
            job.error = str(e)
            job.state = JobState.FAILED.value
            logger.error(f"Job {job.id} failed with exception: {e}")
            return False

    def retry_job(self, job: Job):
        """Handle job retry with exponential backoff"""
        job.attempts += 1
        
        if job.attempts >= job.max_retries:
            # Move to dead letter queue
            job.state = JobState.DEAD.value
            logger.info(f"Job {job.id} moved to DLQ after {job.attempts} attempts")
        else:
            # Calculate backoff delay
            backoff_base = self.config.get("backoff_base", 2)
            delay = backoff_base ** job.attempts
            
            logger.info(f"Job {job.id} will retry in {delay} seconds (attempt {job.attempts}/{job.max_retries})")
            
            # Schedule retry by setting state back to pending
            def retry_after_delay():
                time.sleep(delay)
                job.state = JobState.PENDING.value
                self.update_job(job)
            
            # Run delay in background
            threading.Thread(target=retry_after_delay, daemon=True).start()
        
        self.update_job(job)

    def worker(self, worker_id: int):
        """Worker process that continuously processes jobs"""
        logger.info(f"Worker {worker_id} started")
        
        while not self._shutdown_event.is_set():
            job = self.get_next_pending_job()
            
            if job:
                success = self.execute_job(job)
                
                if success:
                    self.update_job(job)
                else:
                    self.retry_job(job)
            else:
                # No jobs available, wait a bit
                time.sleep(1)
        
        logger.info(f"Worker {worker_id} stopped")

    def start_workers(self, count: int):
        """Start worker threads"""
        if self._workers_running:
            print("Workers are already running")
            return
        
        self._workers_running = True
        self._shutdown_event.clear()
        
        for i in range(count):
            worker_thread = threading.Thread(target=self.worker, args=(i+1,))
            worker_thread.daemon = True
            worker_thread.start()
            self._worker_threads.append(worker_thread)
        
        print(f"Started {count} workers")
        
        # Set up signal handlers for graceful shutdown
        def signal_handler(signum, frame):
            print("\nShutting down workers gracefully...")
            self.stop_workers()
            sys.exit(0)
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Keep main thread alive
        try:
            while self._workers_running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop_workers()

    def stop_workers(self):
        """Stop all worker threads gracefully"""
        if not self._workers_running:
            return
        
        print("Stopping workers...")
        self._shutdown_event.set()
        self._workers_running = False
        
        # Wait for all threads to finish
        for thread in self._worker_threads:
            thread.join(timeout=5)
        
        self._worker_threads.clear()
        print("All workers stopped")

    def get_status(self) -> Dict[str, int]:
        """Get queue status summary"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        status = {}
        for state in JobState:
            cursor.execute('SELECT COUNT(*) FROM jobs WHERE state = ?', (state.value,))
            count = cursor.fetchone()[0]
            status[state.value] = count
        
        conn.close()
        return status

    def get_dlq_jobs(self) -> List[Job]:
        """Get all jobs in Dead Letter Queue"""
        return self.list_jobs(JobState.DEAD.value)

    def retry_dlq_job(self, job_id: str) -> bool:
        """Retry a job from DLQ"""
        job = self.get_job_by_id(job_id)
        if not job or job.state != JobState.DEAD.value:
            return False
        
        # Reset job for retry
        job.state = JobState.PENDING.value
        job.attempts = 0
        job.error = ""
        self.update_job(job)
        
        logger.info(f"Job {job_id} moved from DLQ back to queue")
        return True

def create_cli():
    """Create and configure CLI parser"""
    parser = argparse.ArgumentParser(description='QueueCTL - Background Job Queue System')
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Enqueue command
    enqueue_parser = subparsers.add_parser('enqueue', help='Add a job to the queue')
    enqueue_parser.add_argument('job_json', help='Job JSON string')
    
    # Worker commands
    worker_parser = subparsers.add_parser('worker', help='Manage workers')
    worker_subparsers = worker_parser.add_subparsers(dest='worker_action')
    
    start_parser = worker_subparsers.add_parser('start', help='Start workers')
    start_parser.add_argument('--count', type=int, default=1, help='Number of workers to start')
    
    worker_subparsers.add_parser('stop', help='Stop workers')
    
    # Status command
    subparsers.add_parser('status', help='Show queue status')
    
    # List command
    list_parser = subparsers.add_parser('list', help='List jobs')
    list_parser.add_argument('--state', help='Filter by job state')
    
    # DLQ commands
    dlq_parser = subparsers.add_parser('dlq', help='Dead Letter Queue operations')
    dlq_subparsers = dlq_parser.add_subparsers(dest='dlq_action')
    
    dlq_subparsers.add_parser('list', help='List DLQ jobs')
    
    retry_parser = dlq_subparsers.add_parser('retry', help='Retry DLQ job')
    retry_parser.add_argument('job_id', help='Job ID to retry')
    
    # Config commands
    config_parser = subparsers.add_parser('config', help='Manage configuration')
    config_subparsers = config_parser.add_subparsers(dest='config_action')
    
    set_parser = config_subparsers.add_parser('set', help='Set config value')
    set_parser.add_argument('key', help='Config key')
    set_parser.add_argument('value', help='Config value')
    
    config_subparsers.add_parser('show', help='Show current configuration')
    
    return parser

def main():
    """Main CLI function"""
    parser = create_cli()
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return
    
    config = Config()
    queue = JobQueue(config)
    
    try:
        if args.command == 'enqueue':
            try:
                job_data = json.loads(args.job_json)
                
                # Validate required fields
                if 'id' not in job_data or 'command' not in job_data:
                    print("Error: Job must have 'id' and 'command' fields")
                    return
                
                max_retries = job_data.get('max_retries', config.get('max_retries'))
                job = Job(job_data['id'], job_data['command'], max_retries)
                
                if queue.enqueue(job):
                    print(f"Job '{job.id}' enqueued successfully")
                else:
                    print(f"Failed to enqueue job '{job.id}'")
                    
            except json.JSONDecodeError:
                print("Error: Invalid JSON format")
            except Exception as e:
                print(f"Error: {e}")
        
        elif args.command == 'worker':
            if args.worker_action == 'start':
                queue.start_workers(args.count)
            elif args.worker_action == 'stop':
                queue.stop_workers()
            else:
                print("Use 'queuectl worker start' or 'queuectl worker stop'")
        
        elif args.command == 'status':
            status = queue.get_status()
            print("Queue Status:")
            print("-" * 20)
            for state, count in status.items():
                print(f"{state.capitalize()}: {count}")
            
            total = sum(status.values())
            print(f"Total: {total}")
        
        elif args.command == 'list':
            jobs = queue.list_jobs(args.state)
            
            if not jobs:
                print("No jobs found")
                return
            
            print(f"Jobs ({len(jobs)} found):")
            print("-" * 80)
            print(f"{'ID':<20} {'Command':<30} {'State':<12} {'Attempts':<10} {'Created'}")
            print("-" * 80)
            
            for job in jobs:
                created_short = job.created_at[:19].replace('T', ' ')
                command_short = job.command[:28] + "..." if len(job.command) > 30 else job.command
                print(f"{job.id:<20} {command_short:<30} {job.state:<12} {job.attempts:<10} {created_short}")
        
        elif args.command == 'dlq':
            if args.dlq_action == 'list':
                dlq_jobs = queue.get_dlq_jobs()
                
                if not dlq_jobs:
                    print("No jobs in Dead Letter Queue")
                    return
                
                print(f"Dead Letter Queue ({len(dlq_jobs)} jobs):")
                print("-" * 80)
                print(f"{'ID':<20} {'Command':<30} {'Attempts':<10} {'Last Error'}")
                print("-" * 80)
                
                for job in dlq_jobs:
                    command_short = job.command[:28] + "..." if len(job.command) > 30 else job.command
                    error_short = job.error[:20] + "..." if len(job.error) > 20 else job.error
                    print(f"{job.id:<20} {command_short:<30} {job.attempts:<10} {error_short}")
            
            elif args.dlq_action == 'retry':
                if queue.retry_dlq_job(args.job_id):
                    print(f"Job '{args.job_id}' moved from DLQ back to queue")
                else:
                    print(f"Job '{args.job_id}' not found in DLQ or error occurred")
        
        elif args.command == 'config':
            if args.config_action == 'set':
                try:
                    # Try to convert value to appropriate type
                    value = args.value
                    if value.isdigit():
                        value = int(value)
                    elif value.lower() in ('true', 'false'):
                        value = value.lower() == 'true'
                    
                    config.set(args.key, value)
                    print(f"Config '{args.key}' set to '{value}'")
                except Exception as e:
                    print(f"Error setting config: {e}")
            
            elif args.config_action == 'show':
                print("Current Configuration:")
                print("-" * 20)
                for key, value in config.config.items():
                    print(f"{key}: {value}")
        
        else:
            parser.print_help()
    
    except KeyboardInterrupt:
        print("\nOperation cancelled")
    except Exception as e:
        print(f"Unexpected error: {e}")

if __name__ == '__main__':
    main()
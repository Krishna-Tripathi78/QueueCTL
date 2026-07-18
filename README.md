# QueueCTL - Job Queue System

A command-line job queue system for managing background tasks with retry mechanisms and persistent storage.

## What it does

This project implements a background job processing system that can:
- Add jobs to a queue
- Run multiple workers to process jobs
- Retry failed jobs automatically
- Move permanently failed jobs to a Dead Letter Queue
- Store everything in a database so jobs survive restarts

## How to run it

### Basic setup
```bash
python queuectl.py --help
```

### Add a job
```bash
python queuectl.py enqueue '{"id":"job1","command":"echo hello world"}'
```

### Start workers
```bash
python queuectl.py worker start --count 2
```

### Check status
```bash
python queuectl.py status
```

### List jobs
```bash
python queuectl.py list
python queuectl.py list --state pending
```

### Dead Letter Queue
```bash
python queuectl.py dlq list
python queuectl.py dlq retry job_id
```

### Configuration
```bash
python queuectl.py config show
python queuectl.py config set max_retries 5
```

## How it works

### Job states
- `pending`: waiting to be processed
- `processing`: currently being worked on
- `completed`: finished successfully  
- `failed`: failed but will retry
- `dead`: failed too many times, moved to DLQ

### Retry logic
When a job fails, it waits before retrying:
- 1st retry: wait 2 seconds
- 2nd retry: wait 4 seconds  
- 3rd retry: wait 8 seconds
- After max retries: move to Dead Letter Queue

### Storage
Uses SQLite database to store jobs so they don't get lost when you restart the program.

## Testing

Run the test file to make sure everything works:
```bash
python test_queuectl.py
```

## Architecture

The main components are:
- **Job class**: represents a single job with its metadata
- **JobQueue class**: manages the database and job processing
- **Config class**: handles configuration settings
- **CLI interface**: command-line commands for users

Workers run in separate threads and continuously look for pending jobs to process.

## Known issues

- Jobs with very long output might use a lot of memory
- Only works on one machine (not distributed)
- No job scheduling or priorities yet
- Limited monitoring compared to production systems

## Future improvements

Could add:
- Job priorities
- Scheduled jobs (run at specific times)  
- Web interface for monitoring
- Better error handling
- Job dependencies
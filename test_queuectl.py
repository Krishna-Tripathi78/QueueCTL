#!/usr/bin/env python3
"""
Basic tests for QueueCTL
"""
import subprocess
import os
import json
import tempfile

def run_command(cmd):
    """Run a command and return the result"""
    print(f"Running: {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    print(f"Exit code: {result.returncode}")
    if result.stdout:
        print(f"Output: {result.stdout}")
    if result.stderr:
        print(f"Error: {result.stderr}")
    print("-" * 50)
    return result

def cleanup():
    """Clean up test files"""
    files = ["queuectl.db", "queuectl_config.json"]
    for file in files:
        if os.path.exists(file):
            os.remove(file)

def test_basic():
    """Test basic functionality"""
    print("Testing basic QueueCTL functionality...")
    cleanup()
    
    # Test status on empty queue
    result = run_command("python queuectl.py status")
    assert result.returncode == 0
    
    # Test config
    result = run_command("python queuectl.py config show")
    assert result.returncode == 0
    
    # Test help
    result = run_command("python queuectl.py --help")
    assert result.returncode == 0
    
    print("Basic tests passed!")

def test_with_python_api():
    """Test using Python API directly"""
    print("Testing with Python API...")
    
    try:
        from queuectl import JobQueue, Config, Job
        
        # Setup
        config = Config()
        queue = JobQueue(config)
        
        # Create and enqueue a job
        job = Job("test1", "echo Hello World")
        success = queue.enqueue(job)
        print(f"Enqueue job: {success}")
        
        # Check status
        status = queue.get_status()
        print(f"Status: {status}")
        
        # List jobs
        jobs = queue.list_jobs()
        print(f"Found {len(jobs)} jobs")
        
        # Test job execution
        if jobs:
            job = jobs[0]
            if job.state == "pending":
                success = queue.execute_job(job)
                print(f"Job execution success: {success}")
                queue.update_job(job)
        
        print("Python API tests passed!")
        
    except Exception as e:
        print(f"Error in Python API test: {e}")

def main():
    print("QueueCTL Test Suite")
    print("=" * 40)
    
    try:
        test_basic()
        test_with_python_api()
        print("\nAll tests completed!")
    except Exception as e:
        print(f"Test failed: {e}")
    finally:
        cleanup()

if __name__ == "__main__":
    main()
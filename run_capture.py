import os
import subprocess
import sys
import threading
import time

cmd = [sys.executable, "run_agent.py"] + sys.argv[1:]
timeout = int(os.getenv("RUN_TIMEOUT", "600"))

env = os.environ.copy()
env["PYTHONUNBUFFERED"] = "1"
env["PYTHONFAULTHANDLER"] = "1"

proc = subprocess.Popen(
    cmd,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
    bufsize=1,
    env=env,
)

shutdown_seen = threading.Event()

def _reader():
    for line in proc.stdout:
        sys.stdout.write(line)
        sys.stdout.flush()
        if "Shutdown complete" in line:
            shutdown_seen.set()

def _watchdog():
    shutdown_seen.wait()
    time.sleep(5)
    if proc.poll() is None:
        print("[run_capture] Agent reported shutdown; terminating lingering process", flush=True)
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()

threading.Thread(target=_reader, daemon=True).start()
threading.Thread(target=_watchdog, daemon=True).start()

try:
    proc.wait(timeout=timeout)
except subprocess.TimeoutExpired:
    print(f"\n[run_capture] Timeout after {timeout}s; killing PID {proc.pid}", flush=True)
    proc.kill()
    sys.exit(124)

sys.exit(proc.returncode)
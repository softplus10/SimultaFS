#!/usr/bin/env python3
"""Exercise whole-file locks on two mounts of a disposable shared volume."""

import errno
import fcntl
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time

if len(sys.argv) != 3:
    raise SystemExit("usage: check-flock.py MOUNT_0 MOUNT_1")

first, second = (Path(path) / "flock-test" for path in sys.argv[1:])
first.write_bytes(b"before")
child_code = """
import fcntl
import sys
with open(sys.argv[1], "r+b") as f:
    print("ready", flush=True)
    fcntl.flock(f, fcntl.LOCK_EX)
    print(f.read().decode(), flush=True)
"""


def blocked(path):
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, str(path)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert select.select([proc.stdout], [], [], 10)[0]
        assert proc.stdout.readline().strip() == "ready"
        assert not select.select([proc.stdout], [], [], 0.5)[0]
    except BaseException:
        proc.kill()
        proc.wait(timeout=10)
        raise
    return proc


def must_contend(file):
    try:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        assert error.errno == errno.EWOULDBLOCK
    else:
        raise AssertionError("exclusive flock crossed an existing grant")


with first.open("r+b") as a, second.open("r+b") as b:
    fcntl.flock(a, fcntl.LOCK_SH)
    fcntl.flock(b, fcntl.LOCK_SH | fcntl.LOCK_NB)
    with second.open("r+b") as separate:
        must_contend(separate)
    fcntl.flock(b, fcntl.LOCK_UN)
    fcntl.flock(a, fcntl.LOCK_UN)

    # A duplicated descriptor keeps its open-description lock alive.
    dup = os.dup(a.fileno())
    try:
        fcntl.flock(dup, fcntl.LOCK_EX)
        a.close()
        must_contend(b)

        cancelled = blocked(second)
        cancelled.send_signal(signal.SIGTERM)
        assert cancelled.wait(timeout=10) == -signal.SIGTERM

        waiter = blocked(second)
        try:
            os.pwrite(dup, b"after!", 0)
            # Unlock drains the ordinary write before the waiter observes it.
            fcntl.flock(dup, fcntl.LOCK_UN)
            output, _ = waiter.communicate(timeout=30)
            assert waiter.returncode == 0
            assert output.strip() == "after!"
        finally:
            if waiter.poll() is None:
                waiter.kill()
                waiter.wait(timeout=10)
    finally:
        os.close(dup)

# The final open-description close releases a grant without LOCK_UN.
with first.open("r+b") as a:
    fcntl.flock(a, fcntl.LOCK_EX)
with second.open("r+b") as b:
    # Linux delivers the final FUSE RELEASE asynchronously.
    deadline = time.monotonic() + 10
    while True:
        try:
            fcntl.flock(b, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.05)

first.unlink()
print("distributed flock checks passed", flush=True)

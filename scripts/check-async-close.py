#!/usr/bin/env python3
"""Real FUSE close/fsync/unmount checks through a gated disposable HTTP S3 proxy.

Requires a local HTTP MinIO endpoint and a disposable bucket configured by S3_*.
Uses a unique volume prefix. No existing mounted volume is accessed.
"""
import argparse
import collections
import concurrent.futures
import contextlib
import errno
import http.client
import http.server
import os
from pathlib import Path
import signal
import socket
import subprocess
import threading
import time
import urllib.parse
import uuid

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--binary', required=True)
p.add_argument('--password-file', required=True)
p.add_argument('--work-dir', required=True)
a = p.parse_args()
binary = str(Path(a.binary).resolve())
work = Path(a.work_dir).resolve()
work.mkdir(parents=True, exist_ok=True)
mount = work/'mount'
cache = work/'cache'
mount.mkdir(exist_ok=True)
cache.mkdir(mode=0o700, exist_ok=True)
cache.chmod(0o700)
upstream = urllib.parse.urlsplit(os.environ['S3_ENDPOINT_URL'])
assert upstream.scheme == 'http' and not upstream.path.strip('/'), 'local HTTP S3 endpoint required'
gates = {}
armed = collections.deque()
lock = threading.Lock()
active_requests = {}
expected_disconnects = set()

class Proxy(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def setup(self):
        super().setup()
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def log_message(self, *args):
        pass

    def forward(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
        request_id = object()
        path = urllib.parse.urlsplit(self.path).path
        kind = None
        if self.command == 'PUT':
            if '/namespace/data/' in path and body.startswith(b'SMTFSNPE'):
                kind = 'page'
            elif '/packs/' in path:
                kind = 'pack'
            elif path.endswith('/namespace/root'):
                kind = 'root'
        with lock:
            if armed and armed[0].kind == kind:
                publication = armed.popleft()
                gates[path] = publication
            else:
                publication = gates.get(path) if kind is not None else None
            if publication:
                active_requests[request_id] = publication
        try:
            if publication:
                publication.entered.set()
                assert publication.release.wait(timeout=30), 'test gate was never released'
            with lock:
                deny = publication is not None and publication.denied
            if deny:
                data = b'<Error><Code>AccessDenied</Code></Error>'
                self.send_response(403)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            connection = http.client.HTTPConnection(upstream.hostname, upstream.port or 80, timeout=30)
            try:
                connection.request(self.command, self.path, body=body, headers=dict(self.headers))
                response = connection.getresponse()
                data = response.read()
                self.send_response(response.status)
                for key, value in response.getheaders():
                    if key.lower() not in ('connection', 'transfer-encoding', 'content-length'):
                        self.send_header(key, value)
                self.send_header('Content-Length', response.getheader('Content-Length', '0')
                                 if self.command == 'HEAD' else str(len(data)))
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(data)
            finally:
                connection.close()
        except (BrokenPipeError, ConnectionResetError):
            with lock:
                expected = request_id in expected_disconnects
            if not expected:
                raise
        finally:
            with lock:
                active_requests.pop(request_id, None)
                expected_disconnects.discard(request_id)

    do_GET = do_PUT = do_HEAD = do_DELETE = forward

proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
threading.Thread(target=proxy.serve_forever, daemon=True).start()
common = ['--password-file', str(Path(a.password_file).resolve()),
          '--prefix', 'async-close-'+uuid.uuid4().hex+'/',
          '--endpoint-url', f'http://127.0.0.1:{proxy.server_port}', '--force-path-style']
subprocess.run([binary, 'format', *common], check=True)
process = None
log_path = work/'client.log'
log = open(log_path, 'ab')

def start(*options):
    global process
    process = subprocess.Popen([binary, 'mount', str(mount), *common,
                                '--cache-dir', str(cache), '--metadata-cache-seconds', '0', *options], stdout=log, stderr=log)
    wait(lambda: os.path.ismount(mount), 'mount did not start')

def wait(predicate, message):
    deadline = time.monotonic()+15
    while not predicate():
        assert time.monotonic() < deadline, message
        time.sleep(.01)

def create(name, flags=0):
    return os.open(mount/name, os.O_CREAT | os.O_EXCL | os.O_RDWR | flags, 0o600)

class PublicationGate:
    def __init__(self, kind, denied):
        self.kind = kind
        self.denied = denied
        self.entered = threading.Event()
        self.release = threading.Event()
        if denied:
            self.release.set()

def gate(kind='page', denied=False):
    # Compact inodes have no external revision PUT. Select one immutable COW
    # page in the next publication instead; its unique physical name keeps the
    # gate scoped to that preparation while another inode can still commit.
    publication = PublicationGate(kind, denied)
    with lock:
        assert not armed, 'previous publication gate was never reached'
        armed.append(publication)
    return publication

def release_gates():
    with lock:
        for publication in [*gates.values(), *armed]:
            publication.release.set()

@contextlib.contextmanager
def workers(max_workers):
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
    try:
        yield pool
    finally:
        # Release blocked HTTP requests before waiting for worker futures, also
        # when an assertion fails, so test failures cannot hang pool teardown.
        release_gates()
        pool.shutdown(wait=True)

def blocked(future):
    try:
        future.result(timeout=.1)
    except concurrent.futures.TimeoutError:
        return
    raise AssertionError('operation acknowledged while its S3 commit was blocked')

def stop(expect_error=False, sig=None):
    global process
    if sig is None:
        subprocess.run(['fusermount3', '-u', str(mount)], check=True)
    else:
        process.send_signal(sig)
    result = process.wait(timeout=60)
    assert (result != 0) == expect_error, result
    assert not os.path.ismount(mount), 'mount remained after shutdown'
    process = None

try:
    start()
    with workers(max_workers=4) as pool:
        fd = create('closed')
        # Keep the independent-inode progress check in data preupload, before
        # the shared metadata commit lane. Small inode headers now live in COW
        # leaves; their obsolete external PUT is no longer a valid gate.
        closed_data = b'closed data'.ljust(512, b'\0')
        publication = gate('pack')
        os.write(fd, closed_data)
        entered, release = publication.entered, publication.release
        timestamps = pool.submit(os.utime, mount/'closed', ns=(1_000_000_000, 2_000_000_000))
        assert entered.wait(timeout=10)
        timestamps.result(timeout=.5)  # metadata after buffered data is not fsync
        closed = pool.submit(os.close, fd)
        assert entered.wait(timeout=10)
        closed.result(timeout=.5)  # final close returns before S3 acknowledges
        other = pool.submit(create, 'independent').result(timeout=5)
        os.write(other, b'other data')
        pool.submit(os.fsync, other).result(timeout=5)  # another inode progresses
        os.close(other)
        release.set()
        with (mount/'closed').open('r+b') as settled:
            os.fsync(settled.fileno())
        assert (mount/'closed').read_bytes() == closed_data

        fd = create('barrier')
        publication = gate()
        os.write(fd, b'barrier data')
        entered, release = publication.entered, publication.release
        synced = pool.submit(os.fsync, fd)
        assert entered.wait(timeout=10)
        blocked(synced)
        release.set()
        synced.result(timeout=10)
        os.close(fd)

        # Preparations finishing must not acknowledge fsync before the root CAS.
        fd = create('root-barrier')
        publication = gate('root')
        os.write(fd, b'root-published data')
        synced = pool.submit(os.fsync, fd)
        assert publication.entered.wait(timeout=10)
        blocked(synced)
        publication.release.set()
        synced.result(timeout=10)
        os.close(fd)

        for name, flags in [('sync', os.O_SYNC), ('dsync', os.O_DSYNC)]:
            fd = create(name, flags)
            publication = gate()
            entered, release = publication.entered, publication.release
            written = pool.submit(os.write, fd, b'synchronous')
            assert entered.wait(timeout=10)
            blocked(written)
            release.set()
            assert written.result(timeout=10) == len(b'synchronous')
            os.close(fd)

        fd = create('unmount')
        publication = gate()
        os.write(fd, b'drained data')
        entered, release = publication.entered, publication.release
        os.close(fd)
        assert entered.wait(timeout=10)
        subprocess.run(['fusermount3', '-u', str(mount)], check=True)
        exited = pool.submit(process.wait, timeout=30)
        blocked(exited)
        release.set()
        assert exited.result(timeout=10) == 0
        process = None
    start()
    assert (mount/'closed').read_bytes() == closed_data
    assert (mount/'closed').stat().st_mtime_ns == 2_000_000_000
    assert (mount/'independent').read_bytes() == b'other data'
    assert (mount/'barrier').read_bytes() == b'barrier data'
    assert (mount/'root-barrier').read_bytes() == b'root-published data'
    assert (mount/'unmount').read_bytes() == b'drained data'
    assert (mount/'sync').read_bytes() == b'synchronous'
    assert (mount/'dsync').read_bytes() == b'synchronous'

    # A signal must wait for blocked writeback, including repeated signals
    # during the drain. Verify remote publication by starting a fresh mount.
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        name = 'signal-'+str(sig)
        fd = create(name)
        publication = gate()
        os.write(fd, b'signal-drained data')
        entered, release = publication.entered, publication.release
        os.close(fd)
        assert entered.wait(timeout=10)
        before_drain = log_path.read_text().count('mount shutdown: draining writeback')
        before_report = log_path.read_text().count('mount shutdown still in progress: draining writeback')
        process.send_signal(sig)
        wait(lambda: not os.path.ismount(mount), 'signal did not unmount')
        with workers(max_workers=1) as pool:
            exited = pool.submit(process.wait, timeout=30)
            blocked(exited)
            wait(lambda: log_path.read_text().count('mount shutdown: draining writeback') > before_drain,
                 'writeback drain did not start')
            process.send_signal(signal.SIGTERM)
            process.send_signal(signal.SIGINT)
            wait(lambda: log_path.read_text().count('mount shutdown still in progress: draining writeback') > before_report,
                 'missing writeback wait diagnostic')
            blocked(exited)
            release.set()
            assert exited.result(timeout=10) == 0
        process = None
        start()
        assert (mount/name).read_bytes() == b'signal-drained data'

    fd = create('failed')
    publication = gate(denied=True)
    os.write(fd, b'retained after error')
    os.close(fd)
    wait(lambda: 'background inode commit failed' in log_path.read_text(), 'failure not latched')
    fd = os.open(mount/'failed', os.O_RDWR)
    assert os.pread(fd, 20, 0) == b'retained after error'
    with lock:
        publication.denied = False
    try:
        os.fsync(fd)
    except OSError as error:
        assert error.errno == errno.EIO, error
    else:
        raise AssertionError('prior background failure was hidden')
    os.fsync(fd)  # explicit retry after observing the previous error
    os.close(fd)

    for sig in (None, signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        fd = create('failed-unmount-'+str(sig))
        publication = gate(denied=True)
        os.write(fd, b'cannot be acknowledged')
        before = log_path.read_text().count('background inode commit failed')
        os.close(fd)
        wait(lambda: log_path.read_text().count('background inode commit failed') > before,
             'final failure not latched')
        stop(expect_error=True, sig=sig)
        if sig != signal.SIGHUP:
            start()
    assert 'mount shutdown has uncommitted data' in log_path.read_text()

    # The deadline must cover blocked spawn_blocking commits and runtime cleanup,
    # for both signal shutdown and an external unmount.
    for sig in (signal.SIGTERM, None):
        start('--shutdown-timeout', '1')
        fd = create('deadline-'+str(sig))
        publication = gate()
        os.write(fd, b'deadline may discard this generation')
        entered, release = publication.entered, publication.release
        os.close(fd)
        assert entered.wait(timeout=10)
        before = log_path.read_text().count('mount shutdown deadline exceeded')
        started = time.monotonic()
        try:
            with lock:
                expected = {request for request, selected in active_requests.items() if selected is publication}
                assert expected, 'deadline PUT is no longer blocked'
                expected_disconnects.update(expected)  # Only these live requests may disconnect.
            stop(expect_error=True, sig=sig)
            assert time.monotonic()-started < 4, 'deadline did not bound process shutdown'
            assert log_path.read_text().count('mount shutdown deadline exceeded') > before
        finally:
            release.set()
            def completed():
                with lock:
                    return expected.isdisjoint(active_requests)
            wait(completed, 'deadline PUT did not finish or clear its disconnect expectation')
    assert not expected_disconnects and not armed
    start()
    fd = create('after-deadline')
    os.write(fd, b'normal I/O after expected disconnects')
    os.fsync(fd)
    os.close(fd)
    stop()
    print('Async close checks passed: last-close ownership, cross-file progress, COW-page/root-CAS fsync barriers, '
          'unmount/INT/TERM/HUP drain, repeated signals, remount persistence, deferred errors, '
          'explicit retry, failed signal shutdown, whole-process deadline', flush=True)
finally:
    release_gates()
    if process is not None:
        if os.path.ismount(mount):
            subprocess.run(['fusermount3', '-u', str(mount)], check=True)
        process.wait(timeout=60)
    proxy.shutdown()
    proxy.server_close()
    log.close()

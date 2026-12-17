#!/usr/bin/env python3
"""Disposable localhost MinIO/FUSE crash recovery and small-file writeback comparison.

Requires a pre-created S3_BUCKET and S3_* credentials. Never uses an existing
volume prefix. The cache lives on the work directory's filesystem (not forced tmpfs).
"""
import argparse
import collections
import concurrent.futures
import http.client
import http.server
import json
import os
import sqlite3
import errno
import pathlib
import subprocess
import threading
import time
import urllib.parse
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--baseline-binary')
    parser.add_argument('--password-file', required=True)
    parser.add_argument('--work-dir', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--files', type=int, default=96)
    args = parser.parse_args()
    if not 2 <= args.files <= 1000:
        parser.error('files must be 2..1000')
    upstream = urllib.parse.urlsplit(os.environ['S3_ENDPOINT_URL'])
    if upstream.scheme != 'http' or upstream.hostname not in ('127.0.0.1', 'localhost'):
        parser.error('explicit disposable localhost MinIO endpoint required')
    root = pathlib.Path(args.work_dir).resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    binary = str(pathlib.Path(args.binary).resolve())
    password = str(pathlib.Path(args.password_file).resolve())
    lock = threading.Lock()
    counters = collections.Counter()

    class Proxy(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def forward(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
            started = time.monotonic()
            conn = http.client.HTTPConnection(upstream.hostname, upstream.port, timeout=120)
            try:
                conn.request(self.command, self.path, body=body, headers=dict(self.headers))
                response = conn.getresponse()
                data = response.read()
                self.send_response(response.status)
                for name, value in response.getheaders():
                    if name.lower() not in ('connection', 'content-length', 'transfer-encoding'):
                        self.send_header(name, value)
                self.send_header('Content-Length', response.getheader('Content-Length', '0')
                                 if self.command == 'HEAD' else str(len(data)))
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(data)
                path = urllib.parse.urlsplit(self.path).path
                with lock:
                    counters['requests'] += 1
                    counters[self.command] += 1
                    counters['request_body_bytes'] += len(body)
                    counters['http_milliseconds'] += (time.monotonic() - started) * 1000
                    if self.command == 'PUT':
                        kind = ('pack' if '/packs/' in path else 'page' if body.startswith(b'SMTFSNPE')
                                else 'revision' if '/namespace/data/' in path and not body.startswith(b'SMTFSGCE')
                                else 'root' if path.endswith('/namespace/root') else 'other')
                        counters[kind + '_puts'] += 1
                        counters[kind + '_bytes'] += len(body)
                        if response.status in (409, 412):
                            counters[kind + '_conflicts'] += 1
                    if response.status >= 500:
                        counters['server_errors'] += 1
            finally:
                conn.close()

        do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = forward

    proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
    proxy.daemon_threads = True
    thread = threading.Thread(target=proxy.serve_forever, daemon=True)
    thread.start()
    env = os.environ.copy()
    env['S3_ENDPOINT_URL'] = f'http://127.0.0.1:{proxy.server_port}'
    env['S3_FORCE_PATH_STYLE'] = 'true'
    processes = []
    logs = []

    def snapshot():
        with lock:
            return dict(counters)

    def delta(before):
        after = snapshot()
        return {key: after.get(key, 0) - before.get(key, 0) for key in after.keys() | before.keys()}

    def invoke(exe, prefix, *command):
        return subprocess.run([exe, *command, '--password-file', password, '--prefix', prefix],
                              env=env, check=True, capture_output=True, timeout=120)

    def pending(journal):
        with sqlite3.connect(f"file:{journal / 'pending.sqlite'}?mode=ro", uri=True) as db:
            return db.execute("SELECT count(*) FROM blobs WHERE kind=1").fetchone()[0] + db.execute("SELECT count(*) FROM namespace_state WHERE failed=0").fetchone()[0]

    def start(label, prefix, persistent, exe=binary, delay=2000):
        directory = root / label
        directory.mkdir(exist_ok=True)
        mount = directory / 'mount'
        mount.mkdir(exist_ok=True)
        cache = directory / 'spool'
        cache.mkdir(mode=0o700, exist_ok=True)
        journal = directory / 'encrypted'
        journal.mkdir(mode=0o700, exist_ok=True)
        log = open(directory / 'client.log', 'ab')
        logs.append(log)
        command = [exe, 'mount', str(mount), '--password-file', password, '--prefix', prefix,
                   '--cache-dir', str(cache), '--parallelism', '2', '--s3-requests', '8',
                   '--writeback-delay-ms', str(delay), '--writeback-batch-files', '32',
                   '--metadata-cache-seconds', '20', '--inode-poll-seconds', '3600']
        if persistent:
            command += ['--writeback-cache-dir', str(journal), '--writeback-cache-mib', '64']
        process = subprocess.Popen(command, env=env, stdout=log, stderr=log)
        processes.append((process, mount))
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if os.path.ismount(mount):
                return process, mount, journal
            if process.poll() is not None:
                raise RuntimeError((directory / 'client.log').read_text())
            time.sleep(.02)
        raise RuntimeError('mount deadline expired')

    def stop(process, mount, kill=False):
        if kill:
            process.kill()
            process.wait(timeout=15)
            subprocess.run(['fusermount3', '-uz', str(mount)], check=True, capture_output=True, timeout=15)
        else:
            subprocess.run(['fusermount3', '-u', str(mount)], check=True, capture_output=True, timeout=15)
            assert process.wait(timeout=60) == 0
        processes.remove((process, mount))

    results = {'files': args.files, 'bytes_per_file': 4096, 'durability_test': 'SIGKILL, not host power loss'}
    try:
        # An accepted write and close must survive SIGKILL before the first pack PUT.
        prefix = 'pwb-crash-' + uuid.uuid4().hex + '/'
        invoke(binary, prefix, 'format')
        process, mount, journal = start('crash', prefix, True, delay=5000)
        before = snapshot()
        canary = b'encrypted persistent writeback crash canary!'
        payload = (canary * (4096 // len(canary) + 1))[:4096]
        (mount / 'canary').write_bytes(payload)
        assert pending(journal) > 0
        for path in journal.iterdir():
            assert canary not in path.read_bytes(), 'plaintext appeared in the persistent queue'
        assert delta(before).get('pack_puts', 0) == 0, 'copy already uploaded before crash injection'
        stop(process, mount, kill=True)
        # A separate client can advance the root for another inode without
        # invalidating the pending file's exact baseline.
        other, other_mount, _ = start('independent-client', prefix, False)
        (other_mount / 'independent').write_bytes(b'an independent remote commit')
        with (other_mount / 'independent').open('rb') as f:
            os.fsync(f.fileno())
        stop(other, other_mount)
        before = snapshot()
        process, mount, journal = start('crash', prefix, True, delay=5000)
        assert (mount / 'canary').read_bytes() == payload
        assert (mount / 'independent').read_bytes() == b'an independent remote commit'
        with (mount / 'canary').open('rb') as f:
            os.fsync(f.fileno())
        assert pending(journal) == 0
        results['crash_recovery'] = delta(before)
        results['independent_remote_commit_preserved'] = True
        assert results['crash_recovery'].get('pack_puts', 0) == 1
        stop(process, mount)
        before = snapshot()
        process, mount, journal = start('crash', prefix, True)
        assert (mount / 'canary').read_bytes() == payload
        assert delta(before).get('pack_puts', 0) == 0, 'already committed intent replayed twice'
        stop(process, mount)

        # A conflict isolates its inode while another durable file recovers.
        process, mount, journal = start('conflict', prefix, True, delay=5000)
        (mount / 'conflicted').write_bytes(b'committed baseline')
        with (mount / 'conflicted').open('rb') as f:
            os.fsync(f.fileno())
        (mount / 'conflicted').write_bytes(payload)
        (mount / 'healthy-pending').write_bytes(payload)
        assert pending(journal) > 0
        stop(process, mount, kill=True)
        other, other_mount, _ = start('conflicting-client', prefix, False)
        remote_bytes = b'a newer same-inode remote version'
        (other_mount / 'conflicted').write_bytes(remote_bytes)
        with (other_mount / 'conflicted').open('rb') as f:
            os.fsync(f.fileno())
        stop(other, other_mount)
        process, mount, journal = start('conflict', prefix, True)
        try:
            (mount / 'conflicted').read_bytes()
            raise AssertionError('isolated conflicting inode remained readable')
        except OSError as error:
            assert error.errno in (errno.EIO, errno.EREMOTEIO), error
        assert (mount / 'healthy-pending').read_bytes() == payload
        with (mount / 'healthy-pending').open('rb') as f:
            os.fsync(f.fileno())
        assert pending(journal) > 0, 'conflicting bytes were discarded'
        (mount / 'still-usable').write_bytes(b'healthy after conflict')
        with (mount / 'still-usable').open('rb') as f:
            os.fsync(f.fileno())
        stop(process, mount)
        other, other_mount, _ = start('conflicting-client', prefix, False)
        assert (other_mount / 'conflicted').read_bytes() == remote_bytes
        assert (other_mount / 'healthy-pending').read_bytes() == payload
        stop(other, other_mount)
        results['same_inode_conflict_isolated'] = True

        # Two persistent clients accept local changes from the same root.
        prefix = 'pwb-concurrent-' + uuid.uuid4().hex + '/'
        invoke(binary, prefix, 'format')
        left, left_mount, _ = start('peer-left', prefix, True)
        right, right_mount, _ = start('peer-right', prefix, True)
        before = snapshot()
        def stage_peer(item):
            label, directory = item
            (directory / 'same-name').write_bytes(b'')
            for i in range(4):
                (directory / f'{label}-{i}').write_bytes(bytes([i + 30]) * 4096)
        def flush_peer(item):
            label, directory = item
            for i in range(4):
                with (directory / f'{label}-{i}').open('rb') as file:
                    os.fsync(file.fileno())
        peers = [('left', left_mount), ('right', right_mount)]
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(stage_peer, peers))
            list(pool.map(flush_peer, peers))
        readable = 0
        for _, directory in peers:
            try:
                assert (directory / 'same-name').read_bytes() == b''
                readable += 1
            except OSError as error:
                assert error.errno in (errno.EIO, errno.EREMOTEIO), error
        assert readable == 1, 'same-name collision was not isolated to one client'
        results['simultaneous_persistent_clients'] = delta(before)
        stop(left, left_mount)
        stop(right, right_mount)
        observer, observer_mount, _ = start('peer-observer', prefix, False)
        for label, _ in peers:
            for i in range(4):
                assert (observer_mount / f'{label}-{i}').read_bytes() == bytes([i + 30]) * 4096
        assert (observer_mount / 'same-name').read_bytes() == b''
        stop(observer, observer_mount)

        # The unconfigured baseline and configured new build copy identical files.
        source = root / 'source'
        source.mkdir()
        for index in range(args.files):
            (source / f'file-{index:04}').write_bytes(bytes([index % 251]) * 4096)
        variants = [('after', binary, True)]
        if args.baseline_binary:
            variants.insert(0, ('before', str(pathlib.Path(args.baseline_binary).resolve()), False))
        for label, exe, persistent in variants:
            prefix = 'pwb-copy-' + label + '-' + uuid.uuid4().hex + '/'
            invoke(exe, prefix, 'format')
            process, mount, journal = start(label, prefix, persistent, exe)
            before = snapshot()
            started = time.monotonic()
            subprocess.run(['cp', '-a', str(source) + '/.', str(mount)], check=True, timeout=300)
            copied = time.monotonic()
            copy_counts = delta(before)
            before_fsync = snapshot()
            for path in sorted(mount.iterdir()):
                with path.open('rb') as f:
                    os.fsync(f.fileno())
            finished = time.monotonic()
            results[label] = delta(before)
            results[label].update(copy_requests=copy_counts, fsync_requests=delta(before_fsync),
                                  copy_seconds=copied-started, fsync_seconds=finished-copied,
                                  copy_and_fsync_seconds=finished-started)
            if persistent:
                assert pending(journal) == 0
            stop(process, mount)
            process, mount, _ = start(label, prefix, persistent, exe)
            for index in range(args.files):
                path = mount / f'file-{index:04}'
                assert path.read_bytes() == bytes([index % 251]) * 4096
            stop(process, mount)
        assert results['after'].get('pack_puts', 0) >= args.files, results
        # Every file owns its data objects; there is intentionally no multi-file packing.
        output = pathlib.Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(results, indent=2) + '\n')
        print(json.dumps(results, indent=2))
    finally:
        for process, mount in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=15)
            subprocess.run(['fusermount3', '-uz', str(mount)], capture_output=True, timeout=15)
        for log in logs:
            log.close()
        proxy.shutdown()
        proxy.server_close()


if __name__ == '__main__':
    main()

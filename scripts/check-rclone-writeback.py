#!/usr/bin/env python3
"""Verify rclone S3 disk writeback, atomic CAS and recovery in a fresh local backend.

Creates its own test credentials and private backend/cache directories. It never
reads an rclone configuration or accesses Drive. Kills only its own server, checks
8-way CAS and process-crash recovery, then verifies backend flush. Also grows and shrinks an existing remote
object across directory expiry, pending-write crashes and recovery flushes. Successful
runs remove the owned backend/cache; report and private diagnostic log remain.
"""
import argparse
import concurrent.futures
import datetime
import hashlib
import hmac
import http.client
import json
import os
import secrets
import shutil
import socket
import subprocess
import threading
import time
from pathlib import Path

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rclone', required=True)
    parser.add_argument('--work-dir', required=True)
    args = parser.parse_args()
    os.umask(63)
    work = Path(args.work_dir).resolve()
    work.mkdir(exist_ok=False)
    backend = work / 'backend'
    (backend / 'probe').mkdir(parents=True)
    cache = work / 'cache'
    cache.mkdir()
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    access = 'probe-' + secrets.token_hex(8)
    secret = secrets.token_hex(24)
    env = os.environ.copy()
    env['RCLONE_AUTH_KEY'] = json.dumps(access + ',' + secret)
    proc = None
    log = (work / 'gateway.log').open('wb')

    def start(delay, max_age="5m"):
        nonlocal proc
        proc = subprocess.Popen([args.rclone, 'serve', 's3', str(backend), '--config', '/dev/null', '--addr', f'127.0.0.1:{port}', '--cache-dir', str(cache), '--vfs-cache-mode', 'full', '--vfs-write-back', delay, '--vfs-write-back-max-age', max_age, '--vfs-cache-max-age', '1h', '--etag-hash', 'MD5', '--force-path-style', '--disable=!PartialUploads', '--stats', '0', '--dir-cache-time', '1s'], env=env, stdout=log, stderr=log)
        for _ in range(200):
            try:
                with socket.create_connection(('127.0.0.1', port), timeout=0.1):
                    return
            except OSError:
                if proc.poll() is not None:
                    raise RuntimeError('probe gateway exited')
                time.sleep(0.05)
        raise RuntimeError('probe startup timeout')

    def stop(kill=False):
        nonlocal proc
        if proc is not None and proc.poll() is None:
            proc.kill() if kill else proc.terminate()
            proc.wait(timeout=15)
        proc = None

    def request(method, key, body=b'', condition=None):
        path = '/probe/' + key
        host = f'127.0.0.1:{port}'
        now = datetime.datetime.now(datetime.timezone.utc)
        date = now.strftime('%Y%m%d')
        stamp = now.strftime('%Y%m%dT%H%M%SZ')
        payload = hashlib.sha256(body).hexdigest()
        headers = {'host': host, 'x-amz-date': stamp, 'x-amz-content-sha256': payload}
        if condition:
            headers.update(condition)
        names = ';'.join(sorted(headers))
        canonical = ''.join((k + ':' + headers[k] + '\n' for k in sorted(headers)))
        req = '\n'.join([method, path, '', canonical, names, payload])
        scope = date + '/us-east-1/s3/aws4_request'
        msg = 'AWS4-HMAC-SHA256\n' + stamp + '\n' + scope + '\n' + hashlib.sha256(req.encode()).hexdigest()
        signing = ('AWS4' + secret).encode()
        for x in [date, 'us-east-1', 's3', 'aws4_request']:
            signing = hmac.new(signing, x.encode(), hashlib.sha256).digest()
        signature = hmac.new(signing, msg.encode(), hashlib.sha256).hexdigest()
        headers['Authorization'] = 'AWS4-HMAC-SHA256 Credential=' + access + '/' + scope + ', SignedHeaders=' + names + ', Signature=' + signature
        c = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
        started = time.monotonic()
        try:
            c.request(method, path, body=body if method == 'PUT' else None, headers=headers)
            r = c.getresponse()
            data = r.read()
            return (r.status, r.getheader('ETag'), data, time.monotonic() - started)
        finally:
            c.close()

    def md5(data):
        return '"' + hashlib.md5(data).hexdigest() + '"'
    report = {'scope': 'Local backend; process-crash recovery only, not power-loss durability or multi-gateway safety'}
    success = False
    try:
        start('10m')
        first = b'A' * 32
        second = b'B' * 32
        r = request('PUT', 'root', first, {'if-none-match': '*'})
        assert r[0] == 200, r[0]
        assert r[1] == md5(first)
        report['initial_put_ms'] = r[3] * 1000
        assert not (backend / 'probe/root').exists(), 'writeback was not deferred'
        r = request('GET', 'root')
        assert r[:3] == (200, md5(first), first), r[:2]
        r = request('PUT', 'root', second, {'if-match': md5(first)})
        assert r[0] == 200 and r[1] == md5(second), r[:2]
        assert request('PUT', 'root', b'C' * 32, {'if-match': md5(first)})[0] == 412
        barrier = threading.Barrier(8)

        def contender(i):
            barrier.wait()
            return (i, request('PUT', 'root', bytes([i]) * 32, {'if-match': md5(second)}))
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(contender, range(8)))
        winners = [i for i, r in results if r[0] == 200]
        assert len(winners) == 1, [(i, r[0]) for i, r in results]
        assert all((r[0] in (200, 412) for _, r in results))
        expected = bytes([winners[0]]) * 32
        r = request('GET', 'root')
        assert r[:3] == (200, md5(expected), expected), r[:2]
        report['race'] = {'clients': 8, 'winners': len(winners), 'conflicts': sum((r[0] == 412 for _, r in results))}
        assert not (backend / 'probe/root').exists(), 'remote object appeared before delayed upload'
        stop(kill=True)
        start('10m')
        r = request('GET', 'root')
        assert r[:3] == (200, md5(expected), expected), r[:2]
        assert request('PUT', 'root', b'D' * 32, {'if-match': md5(second)})[0] == 412
        report['process_crash_recovery'] = True
        stop(kill=True)
        start('0s')
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            target = backend / 'probe/root'
            if target.exists() and target.read_bytes() == expected:
                break
            time.sleep(0.1)
        else:
            raise RuntimeError('cached upload did not drain after recovery')
        assert request('GET', 'root')[:3] == (200, md5(expected), expected)
        report['backend_flush_verified'] = True
        # Existing remote versions must survive cache expiry and recovery.
        stop()
        start('10m')
        growth_sizes = [130, 355, 387, 8192, 130, 4096]
        previous = expected
        for i, size in enumerate(growth_sizes):
            expected = bytes([65+i]) * size
            r = request('PUT', 'root', expected, {'if-match': md5(previous)})
            assert r[0] == 200 and r[1] == md5(expected), r[:2]
            assert request('GET', 'root')[:3] == (200, md5(expected), expected)
            time.sleep(1.2)
            assert request('GET', 'root')[:3] == (200, md5(expected), expected)
            previous = expected
        stop(kill=True)
        start('10m')
        assert request('GET', 'root')[:3] == (200, md5(expected), expected)
        time.sleep(1.2)
        assert request('GET', 'root')[:3] == (200, md5(expected), expected)
        stop(kill=True)
        start('0s')
        assert request('GET', 'root')[:3] == (200, md5(expected), expected)
        assert (backend / 'probe/root').read_bytes() == expected
        report['existing_object_growth'] = growth_sizes
        report['directory_expiry_preserves_data_and_etag'] = True
        report['pending_replacement_crash_and_flush_verified'] = True
        # Keep replacing faster than the idle timer, and restart while dirty.
        # Direct backend readback must advance before updates ever become idle.
        stop()
        start('10s', '2s')
        started = time.monotonic()
        versions = set()
        restarted = False
        first_flush = None
        writes = 0
        while time.monotonic() - started < 6:
            value = ('maximum-age-%08d' % writes).encode()
            r = request('PUT', 'root', value, {'if-match': md5(expected)})
            assert r[0] == 200, r[0]
            expected = value
            assert request('GET', 'root')[:3] == (200, md5(expected), expected)
            direct = (backend / 'probe/root').read_bytes()
            if direct.startswith(b'maximum-age-'):
                versions.add(direct)
                if first_flush is None:
                    first_flush = time.monotonic() - started
            writes += 1
            if not restarted and time.monotonic() - started > 0.8:
                stop(kill=True)
                start('10s', '2s')
                restarted = True
            time.sleep(0.15)
        assert len(versions) >= 2, ('continuous replacements never flushed', len(versions))
        assert first_flush is not None and first_flush < 4, first_flush
        report['maximum_dirty_age'] = {'writes': writes, 'backend_versions_while_writing': len(versions), 'first_flush_seconds': first_flush, 'restart_while_dirty': restarted}
        stop()
        start('0s', '2s')
        deadline = time.monotonic() + 30
        while (backend / 'probe/root').read_bytes() != expected:
            assert time.monotonic() < deadline, 'final maximum-age replacement did not drain'
            time.sleep(0.1)
        assert request('GET', 'root')[:3] == (200, md5(expected), expected)
        report['verified'] = True
        success = True
    finally:
        stop()
        log.close()
        if success:
            shutil.rmtree(backend)
            shutil.rmtree(cache)
        report['cleanup_clean'] = not backend.exists() and (not cache.exists())
        (work / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))
if __name__ == '__main__':
    main()

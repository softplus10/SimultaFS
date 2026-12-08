#!/usr/bin/env python3
"""Measure isolated encrypted FUSE directory operations through rclone/Drive.

S3_* credentials are read from the environment. A separate loopback gateway only
accesses a UUID test volume; the production gateway and user volumes are untouched.
Raw rclone header logs and its copied OAuth configuration stay in the private
work directory. Only aggregate counts, timings and status codes enter report.json.
Optional --writeback-seconds changes acknowledgement scope to the gateway's
local disk cache. This test unmounts clients, drains uploads, and verifies bytes
through a new cache-disabled gateway before purging its own UUID volume.
With --cache-only, verification uses the same live gateway's pending objects and
deliberately skips remote persistence. Neither mode tests sudden power loss;
the current VFS close path does not imply an fsync barrier on the server cache.
"""
import argparse
import importlib.util
import hashlib
import urllib.request
import urllib.error
import collections
import concurrent.futures
import contextlib
import datetime
import http.client
import http.server
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import threading
import time
import urllib.parse
import uuid

_trace_spec = importlib.util.spec_from_file_location('request_trace', Path(__file__).with_name('request_trace.py'))
request_trace = importlib.util.module_from_spec(_trace_spec)
_trace_spec.loader.exec_module(request_trace)


def drive_events(path):
    pending, events, request, response = {}, [], None, None
    for line in path.read_text().splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        message = row.get('msg', '')
        stamp = datetime.datetime.fromisoformat(row['time'].replace('Z', '+00:00')).timestamp()
        match = re.search(r'HTTP REQUEST \(req (0x[0-9a-f]+)\)', message)
        if match:
            request = (match[1], stamp)
            continue
        match = re.search(r'HTTP RESPONSE \(req (0x[0-9a-f]+)\)', message)
        if match:
            response = (match[1], stamp)
            continue
        if request:
            match = re.match(r'(GET|POST|PATCH|PUT|DELETE|HEAD) (\S+) HTTP/', message)
            if match:
                method, target = match.groups()
                url = urllib.parse.urlsplit(target)
                query = urllib.parse.parse_qs(url.query)
                category = 'other'
                if '/drive/' in url.path:
                    if '/upload/' in url.path:
                        category = 'upload'
                    elif query.get('alt') == ['media']:
                        category = 'download'
                    elif re.search(r'/files/[^/]+$', url.path):
                        category = 'file'
                    elif url.path.endswith('/files'):
                        category = 'list' if method == 'GET' else 'create'
                pending[request[0]] = dict(start=request[1], method=method, category=category)
                request = None
        if response:
            match = re.match(r'HTTP/\S+ (\d+)', message)
            if match or message.startswith('Error:'):
                event = pending.pop(response[0], None)
                if event:
                    event.update(status=int(match[1]) if match else 0,
                                 seconds=response[1]-event['start'])
                    events.append(event)
                response = None
    return events


def aggregate(events):
    counts = collections.Counter()
    statuses = collections.Counter()
    durations = collections.defaultdict(list)
    for event in events:
        key = event['method'] + (' '+event['category'] if 'category' in event else '')
        counts[key] += 1
        statuses[str(event['status'])] += 1
        durations[key].append(event['seconds'])
    return dict(requests=len(events), methods=dict(sorted(counts.items())),
                statuses=dict(sorted(statuses.items())),
                request_seconds=round(sum(e['seconds'] for e in events), 6),
                latency_ms={k: dict(mean=round(sum(v)/len(v)*1000, 3),
                                   max=round(max(v)*1000, 3)) for k, v in sorted(durations.items())})


def file_bytes(index, size):
    return bytes([index % 256])*size


def s3_aggregate(events):
    result = aggregate(events)
    result['detail'] = dict(sorted(collections.Counter(
        f"{event['method']} {event['category']} {event['status']}" for event in events).items()))
    result['upload_bytes'] = sum(event.get('upload_bytes', 0) for event in events)
    result['response_bytes'] = sum(event.get('response_bytes', 0) for event in events)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--label', required=True)
    parser.add_argument('--work-dir', required=True)
    parser.add_argument('--entries', type=int, default=4)
    parser.add_argument('--copy-directory', action='store_true', help='Copy entries with GNU cp, fsync all and benchmark their directory; skip legacy smoke workloads.')
    parser.add_argument('--cache-only', action='store_true', help='Verify disposable data through the one live gateway cache; skip remote flush/readback and label durability accordingly.')
    parser.add_argument('--latency-ms', type=float, default=0, help='Added round-trip delay per S3 request (0..100 ms).')
    parser.add_argument('--small-bytes', type=int, default=512, help='Seed-file size (8..1048576 bytes).')
    parser.add_argument('--writeback-seconds', type=int, help='Opt into full disk caching and delayed Drive durability (0..3600 seconds); flush and independently verify before cleanup.')
    parser.add_argument('--flush-transfers', type=int, help='Explicit validation-drain concurrency only (1..32); copy uses rclone defaults.')
    parser.add_argument('--flush-timeout-seconds', type=int, default=1800)
    parser.add_argument('--gateway-dir-cache-time', default='1m')
    parser.add_argument('--bucket', default=os.environ.get('S3_BUCKET', 'simultafs-bucket-1'))
    parser.add_argument('--rclone', default=str(Path.home()/'.local/bin/rclone'))
    parser.add_argument('--drive-config', default=str(Path.home()/'.config/rclone/rclone.conf'))
    parser.add_argument('--drive-remote', default='drive-buckets:')
    parser.add_argument('--metadata-cache-seconds', type=int, default=0, help='Client metadata TTL; 0 retains strict benchmark visibility.')
    args = parser.parse_args()
    if not 0 <= args.latency_ms <= 100 or not 8 <= args.small_bytes <= 1048576:
        parser.error('latency must be 0..100 ms and small-bytes 8..1048576')
    if args.writeback_seconds is not None and not 0 <= args.writeback_seconds <= 3600:
        parser.error('writeback-seconds must be 0..3600')
    if args.flush_transfers is not None and (not 1 <= args.flush_transfers <= 32 or args.writeback_seconds is None):
        parser.error('flush-transfers must be 1..32 and requires writeback-seconds')
    if args.flush_timeout_seconds < 1:
        parser.error('flush-timeout-seconds must be positive')
    if args.cache_only and (not args.copy_directory or args.writeback_seconds is None):
        parser.error('cache-only requires copy-directory and writeback-seconds')
    if args.writeback_seconds is not None and args.entries < 1:
        parser.error('writeback verification requires at least one entry')
    if not 1 <= args.entries <= (10000 if args.copy_directory else 64):
        parser.error('--entries must be 1..64, or 1..10000 with --copy-directory')
    binary = str(Path(args.binary).resolve())
    with Path(binary).open('rb') as executable:
        binary_sha256 = hashlib.file_digest(executable,'sha256').hexdigest()
    if not 0 <= args.metadata_cache_seconds <= 300:
        parser.error('metadata-cache-seconds must be 0..300')
    os.umask(0o077)
    work = Path(args.work_dir).resolve()
    work.mkdir(mode=0o700, parents=True, exist_ok=False)
    config = work/'rclone.conf'
    shutil.copyfile(args.drive_config, config)
    prefix = 'directory-bench-'+uuid.uuid4().hex+'/'
    (work/'cleanup.json').write_text(json.dumps(dict(bucket=args.bucket, prefix=prefix)))
    password = work/'password'
    password.write_text(secrets.token_hex(32)+'\n')
    (work/'mount').mkdir()
    (work/'cache').mkdir(mode=0o700)
    access, secret = os.environ['S3_ACCESS_KEY_ID'], os.environ['S3_SECRET_ACCESS_KEY']
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        gateway_port = sock.getsockname()[1]
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        rc_port = sock.getsockname()[1]
    while rc_port == gateway_port:
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            rc_port = sock.getsockname()[1]
    env = os.environ.copy()
    env['RCLONE_AUTH_KEY'] = json.dumps(access+','+secret)
    raw_log = work/'gateway.jsonl'
    console = (work/'gateway-console.log').open('wb')
    gateway_cache_args = ['--vfs-cache-mode=off']
    if args.writeback_seconds is not None:
        gateway_cache_args = ['--vfs-cache-mode=full', '--cache-dir', str(work/'vfs-cache'),
            '--vfs-write-back', str(args.writeback_seconds)+'s', '--vfs-cache-max-age=168h',
            '--vfs-cache-max-size=1G', '--rc', '--rc-addr', f'127.0.0.1:{rc_port}', '--rc-no-auth']
    gateway = subprocess.Popen([args.rclone, 'serve', 's3', args.drive_remote,
        '--config', str(config), '--addr', f'127.0.0.1:{gateway_port}',
        *gateway_cache_args,
        *(['--disable=!PartialUploads'] if args.writeback_seconds is None else []), '--etag-hash=MD5',
        '--force-path-style', '--poll-interval=0', '--dir-cache-time='+args.gateway_dir_cache_time,
        '--dump=headers', '--use-json-log', '--log-file', str(raw_log), '-vv', '--stats=0'],
        env=env, stdout=console, stderr=console)
    events, windows = [], []
    event_lock = threading.Lock()

    class Proxy(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def setup(self):
            super().setup()
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        def log_message(self, *_):
            pass

        def do_request(self):
            started = time.time()
            body = None
            if self.headers.get('Content-Length'):
                body = self.rfile.read(int(self.headers['Content-Length']))
            elif self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
                chunks = []
                while True:
                    line = self.rfile.readline()
                    chunks.append(line)
                    size = int(line.split(b';', 1)[0], 16)
                    if size:
                        chunks.append(self.rfile.read(size+2))
                    else:
                        while True:
                            trailer = self.rfile.readline()
                            chunks.append(trailer)
                            if trailer == b'\r\n':
                                break
                        break
                body = b''.join(chunks)
            time.sleep(args.latency_ms/1000)
            upstream = http.client.HTTPConnection('127.0.0.1', gateway_port, timeout=300)
            status, data = 0, b''
            try:
                upstream.request(self.command, self.path, body=body, headers=dict(self.headers))
                result = upstream.getresponse()
                status = result.status
                data = result.read()
                self.send_response(status)
                for name, value in result.getheaders():
                    if name.lower() not in ('transfer-encoding', 'connection', 'content-length'):
                        self.send_header(name, value)
                self.send_header('Content-Length', str(len(data)))
                self.send_header('Connection', 'close')
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(data)
                self.close_connection = True
            finally:
                upstream.close()
                with event_lock:
                    path = urllib.parse.urlsplit(self.path).path
                    category = ('root' if path.endswith('/namespace/root') else
                        'page' if '/namespace/pages/' in path else
                        'revision' if '/namespace/objects/' in path else
                        'pack' if '/packs/' in path else 'other')
                    events.append(dict(start=started, method=self.command, status=status,
                                       seconds=time.time()-started, category=category,
                                       upload_bytes=len(body or b'') if self.command == 'PUT' else 0,
                                       response_bytes=len(data) if self.command != 'HEAD' else 0))
        do_GET = do_HEAD = do_PUT = do_DELETE = do_POST = do_request

    proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
    proxy.daemon_threads = True
    thread = threading.Thread(target=proxy.serve_forever, daemon=True)
    thread.start()
    client = os.environ.copy()
    client.update(S3_ENDPOINT_URL=f'http://127.0.0.1:{proxy.server_port}',
                  S3_BUCKET=args.bucket, S3_REGION='us-east-1', S3_FORCE_PATH_STYLE='true')
    client.pop('S3_SESSION_TOKEN', None)
    common = ['--password-file', str(password), '--prefix', prefix,
              '--timeout-seconds', '300', '--parallelism', '2']
    mount = work/'mount'
    proc = None
    mount_log = (work/'mount.log').open('wb')

    @contextlib.contextmanager
    def phase(name):
        started = time.time()
        try:
            yield
        finally:
            ended = time.time()
            windows.append(dict(name=name, start=started, end=ended, wall_seconds=ended-started))
            print(name+': '+str(round(ended-started, 3))+'s', flush=True)

    def start():
        nonlocal proc
        proc = subprocess.Popen([binary, 'mount', str(mount), *common,
            '--cache-dir', str(work/'cache'), '--s3-requests', '8', '--inode-poll-seconds', '3600', '--metadata-cache-seconds', str(args.metadata_cache_seconds)],
            env=client, stdout=mount_log, stderr=mount_log)
        for _ in range(6000):
            if os.path.ismount(mount):
                return
            if proc.poll() is not None:
                raise RuntimeError('Mount failed; inspect private mount.log')
            time.sleep(.05)
        raise RuntimeError('Mount timed out')

    def stop():
        nonlocal proc
        subprocess.run(['fusermount3', '-u', str(mount)], check=True)
        assert proc.wait(timeout=300) == 0
        proc = None

    def rc(method, payload=None):
        data=json.dumps(payload or {}).encode()
        request=urllib.request.Request(f'http://127.0.0.1:{rc_port}/'+method,data=data,headers={'Content-Type':'application/json'})
        with urllib.request.urlopen(request,timeout=30) as response:
            return json.load(response)

    flush_stats = {}
    def flush_drive(cycle):
        # All clients are unmounted. Hold the mutable root while dependencies drain.
        if args.flush_transfers is not None:
            rc('options/set', {'main': {'Transfers': args.flush_transfers}})
        initial=rc('vfs/stats')['diskCache']
        flush_stats[cycle]={}
        flush_stats[cycle]['before']={k:initial[k] for k in ('bytesUsed','files','uploadsQueued','uploadsInProgress','erroredFiles','outOfSpace')}
        queue=rc('vfs/queue').get('queue',[])
        roots=[item['id'] for item in queue if item['name'].endswith('/namespace/root')]
        for item_id in roots:rc('vfs/queue-set-expiry',{'id':item_id,'expiry':3600})
        deadline=time.monotonic()+args.flush_timeout_seconds
        while time.monotonic()<deadline:
            queue=rc('vfs/queue').get('queue',[])
            pending=[item for item in queue if not item['name'].endswith('/namespace/root')]
            if not pending:break
            for item in pending:
                if not item['uploading']:
                    try:rc('vfs/queue-set-expiry',{'id':item['id'],'expiry':-1000000000})
                    except urllib.error.HTTPError as e:
                        if e.code!=500:raise
            time.sleep(.5)
        else:raise RuntimeError('dependency flush timeout')
        for item in rc('vfs/queue').get('queue',[]):
            if not item['uploading']:rc('vfs/queue-set-expiry',{'id':item['id'],'expiry':-1000000000})
        while time.monotonic()<deadline:
            stats=rc('vfs/stats')['diskCache']
            if stats['uploadsQueued']==0 and stats['uploadsInProgress']==0:
                assert not stats['erroredFiles'] and not stats['outOfSpace']
                flush_stats[cycle]['after']={k:stats[k] for k in ('bytesUsed','files','uploadsQueued','uploadsInProgress','erroredFiles','outOfSpace')}
                return
            time.sleep(.5)
        raise RuntimeError('root flush timeout')

    def wait_gateway():
        deadline = time.monotonic()+120
        while time.monotonic()<deadline:
            if gateway.poll() is not None:
                raise RuntimeError('Gateway exited; inspect private logs')
            try:
                with socket.create_connection(('127.0.0.1', gateway_port), timeout=.2):
                    return
            except OSError:
                time.sleep(.05)
        raise RuntimeError('Gateway startup timed out')

    success = False
    try:
        wait_gateway()
        with phase('format'):
            subprocess.run([binary, 'format', *common], env=client, check=True)
        with phase('mount_initial'):
            start()
        with phase('mkdir_root'):
            (mount/'parent').mkdir()
        with phase('mkdir_nested'):
            (mount/'parent/entries').mkdir()
        if args.copy_directory:
            source = work/'cp-source'
            source.mkdir()
            sources = []
            for i in range(args.entries):
                local = source/f'file-{i:03}'
                local.write_bytes(file_bytes(i, args.small_bytes))
                local.chmod(0o640)
                os.utime(local, (1700000000+i, 1700000000+i))
                sources.append(local)
            with phase('copy_and_fsync'):
                with phase('copy_files'):
                    subprocess.run(['cp', '--preserve=mode,timestamps', '--',
                                    *map(str, sources), str(mount/'parent/entries')], check=True)
                with phase('fsync_files'):
                    for local in sources:
                        with (mount/'parent/entries'/local.name).open('r+b') as file:
                            os.fsync(file.fileno())
        else:
            with phase('seed'):
                for i in range(args.entries):
                    with (mount/f'parent/entries/file-{i:03}').open('wb') as f:
                        f.write(bytes([i])*args.small_bytes)
                        f.flush()
                        os.fsync(f.fileno())
            source = work/'copy-source'
            copied = bytes(range(256))*256
            source.write_bytes(copied)
            source.chmod(0o640)
            os.utime(source, (1700000000, 1700000000))
            with phase('copy2_64k_fsync'):
                shutil.copy2(source, mount/'copied-small')
                with (mount/'copied-small').open('r+b') as file:
                    os.fsync(file.fileno())
            assert (mount/'copied-small').read_bytes() == copied
            cp_source = work/'cp-source'
            cp_source.mkdir()
            cp_files = []
            for i in range(8):
                local = cp_source/f'cp-{i:02}'
                local.write_bytes(bytes([i])*4096)
                local.chmod(0o640)
                os.utime(local, (1700000000+i, 1700000000+i))
                cp_files.append(local)
            with phase('prepare_cp_batch'):
                (mount/'cp-batch').mkdir()
            with phase('cp_batch_8_files_fsync'):
                subprocess.run(['cp', '--preserve=mode,timestamps', '--', *map(str, cp_files), str(mount/'cp-batch')], check=True)
                for local in cp_files:
                    with (mount/'cp-batch'/local.name).open('r+b') as file:
                        os.fsync(file.fileno())
            for i, local in enumerate(cp_files):
                target = mount/'cp-batch'/local.name
                assert target.read_bytes() == bytes([i])*4096
                assert target.stat().st_mode & 0o777 == 0o640
                assert int(target.stat().st_mtime) == 1700000000+i
        stop()
        with phase('mount_cold'):
            start()
        for name in ('list_stat_cold', 'list_stat_repeat'):
            time.sleep(1.1)  # Expire the existing one-second FUSE attribute TTL.
            with phase(name):
                with os.scandir(mount/'parent/entries') as entries:
                    sizes = {entry.name: entry.stat().st_size for entry in entries}
                assert sizes == {f'file-{i:03}': args.small_bytes for i in range(args.entries)}
        stop()
        if args.cache_only:
            with phase('mount_for_cache_readback'):
                start()
            def verify_cached_file(i):
                target = mount/f'parent/entries/file-{i:03}'
                assert target.read_bytes() == file_bytes(i, args.small_bytes)
                stat = target.stat()
                assert stat.st_mode & 0o777 == 0o640
                assert int(stat.st_mtime) == 1700000000+i
            with phase('verify_all_cached_files'):
                with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                    list(pool.map(verify_cached_file, range(args.entries)))
            stop()
        elif args.writeback_seconds is not None:
            with phase('flush_to_drive'):
                flush_drive('initial')
            if not args.copy_directory:
                # Exercise the normal steady state, with existing objects already
                # present on Drive, rather than only a never-uploaded new volume.
                with phase('mount_after_flush'):
                    start()
                with phase('mkdir_after_flush'):
                    (mount/'after-flush').mkdir()
                with phase('overwrite_fsync_after_flush'):
                    with (mount/'parent/entries/file-000').open('r+b') as file:
                        file.write(b'updated!');file.flush();os.fsync(file.fileno())
                stop()
                with phase('flush_after_updates'):
                    flush_drive('after_updates')
            gateway.terminate();gateway.wait(timeout=120)
            # A separate cache-disabled server proves the Drive copy is readable.
            gateway=subprocess.Popen([args.rclone,'serve','s3',args.drive_remote,
                '--config',str(config),'--addr',f'127.0.0.1:{gateway_port}',
                '--vfs-cache-mode=off','--disable=!PartialUploads','--etag-hash=MD5',
                '--force-path-style','--poll-interval=0','--dir-cache-time='+args.gateway_dir_cache_time,
                '--dump=headers','--use-json-log','--log-file',str(raw_log),'-vv','--stats=0'],
                env=env,stdout=console,stderr=console)
            wait_gateway()
            with phase('mount_without_gateway_cache'):
                start()
            if args.copy_directory:
                for name in ('list_stat_drive_cold', 'list_stat_drive_repeat'):
                    time.sleep(1.1)
                    with phase(name):
                        with os.scandir(mount/'parent/entries') as entries:
                            sizes = {entry.name: entry.stat().st_size for entry in entries}
                        assert sizes == {f'file-{i:03}': args.small_bytes for i in range(args.entries)}
                def verify_file(i):
                    target = mount/f'parent/entries/file-{i:03}'
                    assert target.read_bytes() == file_bytes(i, args.small_bytes)
                    stat = target.stat()
                    assert stat.st_mode & 0o777 == 0o640
                    assert int(stat.st_mtime) == 1700000000+i
                with phase('verify_all_drive_files_without_cache'):
                    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                        list(pool.map(verify_file, range(args.entries)))
            else:
                with phase('verify_drive_data_without_cache'):
                    for i in range(args.entries):
                        expected=(b'updated!'+bytes(args.small_bytes-8)) if i==0 else bytes([i])*args.small_bytes
                        assert (mount/f'parent/entries/file-{i:03}').read_bytes()==expected
                    assert (mount/'copied-small').read_bytes() == copied
                    copied_stat=(mount/'copied-small').stat()
                    assert copied_stat.st_mode & 0o777 == 0o640 and int(copied_stat.st_mtime)==1700000000
                    for i, local in enumerate(cp_files):
                        target = mount/'cp-batch'/local.name
                        assert target.read_bytes() == bytes([i])*4096
                        assert target.stat().st_mode & 0o777 == 0o640
                        assert int(target.stat().st_mtime) == 1700000000+i
                    assert (mount/'after-flush').is_dir()
                    assert (mount/'parent/entries').stat().st_nlink==2
            stop()
        success = True
    finally:
        if proc is not None:
            if os.path.ismount(mount):
                stop()
            else:
                proc.terminate()
                proc.wait(timeout=300)
        proxy.shutdown()
        proxy.server_close()
        thread.join(timeout=10)
        gateway.terminate()
        gateway.wait(timeout=120)
        console.close()
        mount_log.close()
        drive = drive_events(raw_log)
        traces = request_trace.read([work/'mount.log'])
        report = dict(metadata_cache_seconds=args.metadata_cache_seconds, label=args.label, entries=args.entries, verified=success, added_round_trip_ms=args.latency_ms, small_bytes=args.small_bytes,
                      binary_sha256=binary_sha256, copy_directory=args.copy_directory,
                      verification_scope='single gateway cache' if args.cache_only else 'Drive after flush' if args.writeback_seconds is not None else 'write-through gateway',
                      source_bytes=args.entries*args.small_bytes, gateway_dir_cache_time=args.gateway_dir_cache_time,
                      s3_total=s3_aggregate(events),
                      drive_total=aggregate([r for r in drive if r['category'] != 'other']),
                      drive_latency_scope='HTTP request to response headers; summed overlapping requests are not wall time',
                      phases=[])
        if args.writeback_seconds is not None:
            report.update(gateway_cache=dict(mode='full',write_back_seconds=args.writeback_seconds,
                max_age_hours=168,max_size='1GiB',ack_scope='local disk cache',verification_flush_transfers=args.flush_transfers),
                flush=flush_stats,drive_readback_without_cache=success and not args.cache_only)
        for window in windows:
            selected = lambda rows: [r for r in rows if window['start'] <= r['start'] < window['end']]
            report['phases'].append(dict(name=window['name'], wall_seconds=round(window['wall_seconds'], 6),
                s3=s3_aggregate(selected(events)),
                drive=aggregate([r for r in selected(drive) if r['category'] != 'other'])))
            if traces:
                report['phases'][-1]['request_trace'] = request_trace.summarize(traces, window['start'], window['end'])
        (work/'report.json').write_text(json.dumps(report, indent=2)+'\n')
        if success:
            subprocess.run([args.rclone, 'purge', args.drive_remote+args.bucket+'/'+prefix,
                            '--config', str(config), '--log-level=ERROR'], check=True)
            password.unlink()
            config.unlink()
            if args.writeback_seconds is not None:
                shutil.rmtree(work/'vfs-cache')
        print('Sanitized aggregate report: '+str(work/'report.json'), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

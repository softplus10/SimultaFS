#!/usr/bin/env python3
"""Profile filesystem operations and contention on a disposable loopback MinIO.

Uses generated test credentials, a fresh volume and independent FUSE processes.
Records HTTP attempts per client without logging signed headers or object paths.
No existing S3/Drive endpoint or volume is accessed.
"""
import argparse
import collections
import concurrent.futures
import contextlib
import datetime
import hashlib
import http.client
import http.server
import importlib.util
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import threading
import time
import urllib.parse
import urllib.request
import uuid

_trace_spec = importlib.util.spec_from_file_location('request_trace', Path(__file__).with_name('request_trace.py'))
request_trace = importlib.util.module_from_spec(_trace_spec)
_trace_spec.loader.exec_module(request_trace)

spec = importlib.util.spec_from_file_location('namespace_drive_bench', Path(__file__).with_name('bench-namespace-contention.py'))
helpers = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helpers)


def sha256(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def summarize(events):
    result = helpers.aggregate(events)
    result['detail'] = dict(sorted(collections.Counter(
        f"{e['method']} {e['category']} {e['status']}" for e in events).items()))
    result['root_put_attempts'] = sum(e['method'] == 'PUT' and e['category'] == 'root' for e in events)
    result['root_put_applied'] = sum(e['method'] == 'PUT' and e['category'] == 'root' and e['status'] == 200 for e in events)
    result['root_put_conflicts'] = sum(e['method'] == 'PUT' and e['category'] == 'root' and e['status'] == 412 for e in events)
    result['by_client'] = {str(client): dict(requests=sum(e['client'] == client for e in events),
        root_conflicts=sum(e['client'] == client and e['method'] == 'PUT' and e['category'] == 'root' and e['status'] == 412 for e in events))
        for client in sorted({e['client'] for e in events})}
    result['response_bytes'] = sum(e.get('response_bytes', 0) for e in events)
    result['upload_bytes'] = sum(e.get('upload_bytes', 0) for e in events)
    result['upload_bytes_by_category'] = {category: sum(e.get('upload_bytes', 0) for e in events if e['category'] == category) for category in sorted({e['category'] for e in events if e['method'] == 'PUT'})}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--minio', required=True)
    parser.add_argument('--label', required=True)
    parser.add_argument('--work-dir', required=True)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--data-parent', help='Optional temporary data parent, e.g. /dev/shm to isolate disk fsync costs.')
    parser.add_argument('--latency-ms', type=float, default=0,
                        help='Optional added round-trip delay per HTTP attempt; zero is native MinIO.')
    parser.add_argument('--copy-only', action='store_true', help='Stop after the verified eight-file cp workload.')
    parser.add_argument('--directory-entries', type=int, default=0, help='Benchmark cold and repeated ls -ln of this many empty files (1..10000).')
    parser.add_argument('--background-entries', type=int, default=0, help='Other files outside the measured directory (0..10000).')
    parser.add_argument('--directory-file-bytes', type=int, default=0, help='Bytes per foreground file for directory-only benchmarks (0..65536).')
    parser.add_argument('--metadata-updates', type=int, default=0, help='Alternate chmod on one file and measure upload/retained bytes (0..10000).')
    parser.add_argument('--file-updates', type=int, default=0, help='Overwrite and fsync one small file repeatedly (0..10000).')
    parser.add_argument('--update-files', type=int, default=1, help='Spread updates across this many foreground files.')
    parser.add_argument('--seed-fsync', action='store_true', help='Explicitly fsync each seeded nonempty FUSE file.')
    parser.add_argument('--seed-helper', help='Matching directory_seed executable for bounded atomic import; measurement still uses FUSE.')
    parser.add_argument('--metadata-cache-seconds', type=int, default=0, help='Client metadata TTL; 0 retains strict benchmark visibility.')
    args = parser.parse_args()
    if not 1 <= args.rounds <= 20 or not 0 <= args.latency_ms <= 100:
        parser.error('rounds must be 1..20 and added latency 0..100 ms')
    if not 0 <= args.metadata_cache_seconds <= 300:
        parser.error('metadata-cache-seconds must be 0..300')
    if not 0 <= args.directory_entries <= 10000 or not 0 <= args.background_entries <= 10000:
        parser.error('directory/background entries must be 0..10000')
    if not 0 <= args.metadata_updates <= 10000 or (args.metadata_updates and not args.directory_entries):
        parser.error('metadata updates require directory entries and must be 0..10000')
    if not 0 <= args.file_updates <= 10000 or (args.file_updates and not args.directory_entries):
        parser.error('file updates require directory entries and must be 0..10000')
    if args.metadata_updates and args.file_updates:
        parser.error('choose either metadata-updates or file-updates')
    if args.update_files < 1 or (args.directory_entries and args.update_files > args.directory_entries):
        parser.error('update files must be 1..directory-entries')
    if not 0 <= args.directory_file_bytes <= 65536:
        parser.error('directory file bytes must be 0..65536')
    if args.background_entries and not args.directory_entries:
        parser.error('background entries require --directory-entries')
    if args.metadata_cache_seconds and not (args.copy_only or args.directory_entries):
        parser.error('cached metadata requires --copy-only; contention assertions expect immediate visibility')
    os.umask(0o077)
    work = Path(args.work_dir).resolve()
    work.mkdir(parents=True, mode=0o700, exist_ok=False)
    data = (Path(args.data_parent).resolve()/('simultafs-minio-'+uuid.uuid4().hex)) if args.data_parent else work/'minio-data'
    data.mkdir(mode=0o700)
    filesystem = subprocess.check_output(['stat','-f','-c','%T',str(data)],text=True).strip()
    password = work/'password'
    password.write_text(secrets.token_hex(32)+'\n')
    binary, minio = str(Path(args.binary).resolve()), str(Path(args.minio).resolve())
    upstream_port, console_port = port(), port()
    while console_port == upstream_port:
        console_port = port()
    access, secret = 'bench-'+secrets.token_hex(6), secrets.token_urlsafe(32)
    env = os.environ.copy()
    env.update(MINIO_ROOT_USER=access, MINIO_ROOT_PASSWORD=secret, MINIO_BROWSER='off',
               S3_ACCESS_KEY_ID=access, S3_SECRET_ACCESS_KEY=secret, S3_REGION='us-east-1',
               S3_BUCKET='namespace-benchmark', S3_FORCE_PATH_STYLE='true')
    for name in ('S3_SESSION_TOKEN', 'AWS_SESSION_TOKEN'):
        env.pop(name, None)
    server_log = (work/'minio.log').open('wb')
    server = subprocess.Popen([minio, 'server', str(data), '--address', f'127.0.0.1:{upstream_port}',
        '--console-address', f'127.0.0.1:{console_port}', '--quiet'], env=env, stdout=server_log, stderr=server_log)
    events, phases, event_lock = [], [], threading.Lock()

    class Proxy(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def setup(self):
            super().setup()
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        def log_message(self, *_):
            pass

        def forward(self):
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
            upstream = http.client.HTTPConnection('127.0.0.1', upstream_port, timeout=60)
            status = 0
            try:
                if args.latency_ms:
                    time.sleep(args.latency_ms/1000)
                upstream.request(self.command, self.path, body=body, headers=dict(self.headers))
                response = upstream.getresponse()
                status = response.status
                payload = response.read()
                self.send_response(status)
                for key, value in response.getheaders():
                    if key.lower() not in ('transfer-encoding', 'connection', 'content-length'):
                        self.send_header(key, value)
                self.send_header('Content-Length', str(len(payload)))
                self.send_header('Connection', 'close')
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(payload)
                self.close_connection = True
            finally:
                upstream.close()
                path = urllib.parse.urlsplit(self.path).path
                category = 'pack' if '/packs/' in path else helpers.s3_category(self.path)
                with event_lock:
                    events.append(dict(start=started, method=self.command, status=status,
                        seconds=time.time()-started, category=category, client=self.server.client_id, response_bytes=len(payload), upload_bytes=len(body or b'') if self.command == 'PUT' else 0))
        do_GET = do_PUT = do_HEAD = do_DELETE = do_POST = forward

    proxies, threads, clients = [], [], []
    mounts, processes, logs = [], [None]*8, []
    prefix = 'minio-namespace-'+uuid.uuid4().hex+'/'
    common = ['--prefix', prefix, '--password-file', str(password), '--timeout-seconds', '60', '--parallelism', '2']
    verified = False
    configured_latency = args.latency_ms
    if args.directory_entries:
        args.latency_ms = 0  # Seed and mount without adding WAN latency.

    def start(client):
        processes[client] = subprocess.Popen([binary, 'mount', str(mounts[client]), *common,
            '--cache-dir', str(work/f'cache-{client}'), '--s3-requests', '8', '--inode-poll-seconds', '3600', '--metadata-cache-seconds', str(args.metadata_cache_seconds)],
            env=clients[client], stdout=logs[client], stderr=logs[client])
        deadline = time.monotonic()+60
        while not os.path.ismount(mounts[client]):
            if processes[client].poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError(f'Mount {client} failed; inspect private logs')
            time.sleep(.02)

    def stop(client):
        process = processes[client]
        if process is None:
            return
        if os.path.ismount(mounts[client]):
            subprocess.run(['fusermount3', '-u', str(mounts[client])], check=True)
        elif process.poll() is None:
            process.terminate()
        result = process.wait(timeout=60)
        processes[client] = None
        if result:
            raise RuntimeError(f'Mount {client} exited with {result}')

    @contextlib.contextmanager
    def phase(name, **properties):
        started = time.time()
        with event_lock:
            first = len(events)
        try:
            yield properties
        finally:
            ended = time.time()
            with event_lock:
                selected = list(events[first:])
            # Syscalls returning success must have finished their publication.
            row = dict(name=name, wall_seconds=ended-started, s3=summarize(selected), _start=started, _end=ended, **properties)
            phases.append(row)
            print(f"{name}: {(ended-started)*1000:.3f} ms, {len(selected)} S3 requests, "
                  f"{row['s3']['root_put_conflicts']} root conflicts", flush=True)

    def write_sync(path, payload):
        with path.open('r+b') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())

    def create_empty(path):
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.close(fd)

    try:
        for _ in range(400):
            try:
                with urllib.request.urlopen(f'http://127.0.0.1:{upstream_port}/minio/health/ready', timeout=.3):
                    break
            except OSError:
                if server.poll() is not None:
                    raise RuntimeError('MinIO failed; inspect private minio.log')
                time.sleep(.05)
        else:
            raise RuntimeError('MinIO readiness timed out')
        for i in range(8):
            proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
            proxy.daemon_threads = True
            proxy.client_id = i
            thread = threading.Thread(target=proxy.serve_forever, daemon=True)
            thread.start()
            proxies.append(proxy)
            threads.append(thread)
            client = env.copy()
            client['S3_ENDPOINT_URL'] = f'http://127.0.0.1:{proxy.server_port}'
            clients.append(client)
            mount, cache = work/f'mount-{i}', work/f'cache-{i}'
            mount.mkdir()
            cache.mkdir(mode=0o700)
            mounts.append(mount)
            logs.append((work/f'mount-{i}.log').open('ab'))
        with phase('format', setup=True):
            subprocess.run([binary, 'format', *common, '--create-bucket'], env=clients[0], check=True)
        with phase('mount', setup=True):
            start(0)
        m = mounts[0]
        if args.directory_entries:
            # Attribute mutations need files owned by the mounting user. The
            # library import intentionally follows Volume::create defaults (uid 0).
            if args.seed_helper and not (args.metadata_updates or args.file_updates):
                stop(0)
                with phase('seed_directory', setup=True):
                    subprocess.run([str(Path(args.seed_helper).resolve()), str(password), prefix,
                        str(args.directory_entries), str(args.background_entries),
                        str(args.directory_file_bytes), str(work/'seed-cache')], env=clients[0], check=True)
                start(0)
            else:
                (m/'target').mkdir()
                (m/'background').mkdir()
                paths = [m/'target'/f'file-{i:05}.png' for i in range(args.directory_entries)]
                paths += [m/'background'/f'other-{i:05}' for i in range(args.background_entries)]
                payload = bytes([73]) * args.directory_file_bytes
                def seed(path):
                    if payload and path.parent.name == 'target':
                        with path.open('xb') as stream:
                            stream.write(payload)
                            if args.seed_fsync:
                                stream.flush()
                                os.fsync(stream.fileno())
                    else:
                        create_empty(path)
                with phase('seed_directory', setup=True):
                    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                        list(pool.map(seed, paths))
                    stop(0)  # Include all writeback in the seed publication counts.
                start(0)  # A fresh process also discards the inode/radix caches.
            target = mounts[0]/'target'
            args.latency_ms = configured_latency
            with phase('list_attributes_cold'):
                subprocess.run(['ls', '-ln', str(target)], stdout=subprocess.DEVNULL,
                               check=True, timeout=300)
            time.sleep(1.1)  # Expire kernel READDIRPLUS attributes before repeating.
            with phase('list_attributes_repeat'):
                subprocess.run(['ls', '-ln', str(target)], stdout=subprocess.DEVNULL,
                               check=True, timeout=300)
            assert len(os.listdir(target)) == args.directory_entries
            if args.directory_file_bytes:
                with phase('verify_file_contents'):
                    for i in [0,args.directory_entries-1]:
                        assert (target/f'file-{i:05}.png').read_bytes() == bytes([73])*args.directory_file_bytes
            if args.metadata_updates or args.file_updates:
                args.latency_ms = 0
                def inventory_bytes():
                    output = subprocess.check_output([binary, 's3', 'usage', '--prefix', prefix,
                        '--max-objects', '100000'], env=clients[0], text=True)
                    return {line.split(':',1)[0]: int(line.split(':',1)[1])
                            for line in output.splitlines() if line.startswith('Current listed')}
                before_inventory = inventory_bytes()
                operation = 'metadata_updates' if args.metadata_updates else 'file_updates'
                with phase(operation, updates=args.metadata_updates or args.file_updates, update_files=args.update_files, added_round_trip_ms=0) as row:
                    for i in range(args.metadata_updates or args.file_updates):
                        if args.metadata_updates:
                            os.chmod(target/f'file-{i % args.update_files:05}.png', (0o640 if i % 2 == 0 else 0o660) if args.update_files > 1 else (0o640 if i % 2 == 0 else 0o600))
                        else:
                            write_sync(target/f'file-{i % args.update_files:05}.png', i.to_bytes(8,'little') + b'fsync-data')
                if args.file_updates and args.update_files == 1:
                    expected = (args.file_updates-1).to_bytes(8,'little') + b'fsync-data'
                    assert (target/'file-00000.png').read_bytes() == expected + bytes([73]) * max(0,args.directory_file_bytes-len(expected))
                phases[-1]['inventory_before'] = before_inventory
                phases[-1]['inventory_after'] = inventory_bytes()
                args.latency_ms = configured_latency
            verified = True
            return 0  # finally still unmounts, records the report and deletes test data.
        with phase('mkdir_root'):
            (m/'a').mkdir()
        with phase('mkdir_nested'):
            (m/'a/nested').mkdir()
        with phase('create_empty_file'):
            create_empty(m/'a/file')
        with phase('write_inline_fsync'):
            write_sync(m/'a/file', b'inline payload')
        with phase('write_128k_fsync'):
            write_sync(m/'a/file', b'x'*(128*1024))
        with phase('chmod'):
            os.chmod(m/'a/file', 0o640)
        with phase('truncate_fsync'):
            with (m/'a/file').open('r+b') as stream:
                stream.truncate(8)
                stream.flush()
                os.fsync(stream.fileno())
        with phase('read_file_warm'):
            assert (m/'a/file').read_bytes() == b'x'*8
        with phase('stat_cached'):
            assert (m/'a/file').stat().st_size == 8
        time.sleep(1.1)
        with phase('stat_expired'):
            assert (m/'a/file').stat().st_size == 8
        with phase('list_names_warm'):
            assert set(os.listdir(m/'a')) == {'file', 'nested'}
        with phase('rename_file_same_parent'):
            (m/'a/file').rename(m/'a/renamed')
        with phase('rename_file_cross_parent'):
            (m/'a/renamed').rename(m/'a/nested/moved')
        with phase('link_file'):
            os.link(m/'a/nested/moved', m/'a/alias')
        with phase('unlink_one_link'):
            (m/'a/alias').unlink()
        with phase('rename_directory_cross_parent'):
            (m/'a/nested').rename(m/'moved-directory')
        with phase('unlink_final_link'):
            (m/'moved-directory/moved').unlink()
        with phase('rmdir_empty'):
            (m/'moved-directory').rmdir()
        source = work/'copy-source'
        payload = bytes(range(256))*256
        source.write_bytes(payload)
        source.chmod(0o640)
        os.utime(source, (1700000000, 1700000000))
        with phase('copy2_64k_fsync'):
            shutil.copy2(source, m/'copied-small')
            with (m/'copied-small').open('r+b') as stream:
                os.fsync(stream.fileno())
        assert (m/'copied-small').read_bytes() == payload
        assert (m/'copied-small').stat().st_mode & 0o777 == 0o640
        assert int((m/'copied-small').stat().st_mtime) == 1700000000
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
            (m/'cp-batch').mkdir()
        with phase('cp_batch_8_files_fsync'):
            subprocess.run(['cp', '--preserve=mode,timestamps', '--', *map(str, cp_files), str(m/'cp-batch')], check=True)
            for local in cp_files:
                with (m/'cp-batch'/local.name).open('r+b') as file:
                    os.fsync(file.fileno())
        for i, local in enumerate(cp_files):
            target = m/'cp-batch'/local.name
            assert target.read_bytes() == bytes([i])*4096
            assert target.stat().st_mode & 0o777 == 0o640
            assert int(target.stat().st_mtime) == 1700000000+i
        if args.copy_only:
            verified = True
            return 0
        with phase('prepare_listing', setup=True):
            (m/'listing').mkdir()
            for i in range(4):
                create_empty(m/f'listing/file-{i}')
                write_sync(m/f'listing/file-{i}', bytes([i])*512)
        stop(0)
        with phase('remount', setup=True):
            start(0)
        with phase('list_stat_cold_4'):
            assert {entry.name:entry.stat().st_size for entry in os.scandir(m/'listing')} == {f'file-{i}':512 for i in range(4)}
        time.sleep(1.1)
        with phase('list_stat_repeat_4'):
            assert {entry.name:entry.stat().st_size for entry in os.scandir(m/'listing')} == {f'file-{i}':512 for i in range(4)}
        with phase('prepare_contention', setup=True):
            (m/'shared').mkdir()
            for i in range(8):
                (m/f'parent-{i}').mkdir()
        with phase('mount_other_clients', setup=True):
            for i in range(1,8):
                start(i)
        for count in (1,2,4,8):
            for scenario in ('disjoint','same_parent','same_name'):
                for repetition in range(args.rounds):
                    barrier = threading.Barrier(count)
                    def worker(i):
                        parent = f'parent-{i}' if scenario == 'disjoint' else 'shared'
                        name = f'{scenario}-{count}-{repetition}-'+('race' if scenario=='same_name' else str(i))
                        barrier.wait()
                        started = time.monotonic()
                        try:
                            (mounts[i]/parent/name).mkdir()
                            outcome = 'created'
                        except FileExistsError:
                            outcome = 'exists'
                        except OSError as error:
                            outcome = f'errno_{error.errno}'
                        return dict(client=i, seconds=time.monotonic()-started, outcome=outcome)
                    with phase(f'{scenario}_{count}', clients=count, repetition=repetition) as row:
                        with concurrent.futures.ThreadPoolExecutor(max_workers=count) as pool:
                            outcomes = list(pool.map(worker,range(count)))
                        row['operations'] = outcomes
                    expected = 1 if scenario == 'same_name' else count
                    successes = [o for o in outcomes if o['outcome']=='created']
                    row['verified'] = len(successes)==expected and all(o['outcome'] in ('created','exists') for o in outcomes)
                    phases[-1]['verified'] = row['verified']
                    for outcome in successes:
                        i = outcome['client']
                        observer = mounts[(i+1)%count]
                        parent = f'parent-{i}' if scenario=='disjoint' else 'shared'
                        name = f'{scenario}-{count}-{repetition}-'+('race' if scenario=='same_name' else str(i))
                        assert (observer/parent/name).is_dir()
        expected_names = set(os.listdir(m/'shared'))
        time.sleep(1.1)
        for mount in mounts:
            assert set(os.listdir(mount/'shared')) == expected_names
            assert (mount/'shared').stat().st_nlink == 2+len(expected_names)
        verified = all(p.get('verified',True) for p in phases)
    finally:
        cleanup_errors = []
        for i in range(len(mounts)):
            try:
                stop(i)
            except Exception as error:
                cleanup_errors.append(str(error))
        for proxy in proxies:
            proxy.shutdown()
            proxy.server_close()
        for thread in threads:
            thread.join(timeout=5)
        for log in logs:
            log.close()
        server.terminate()
        server.wait(timeout=30)
        server_log.close()
        password.unlink(missing_ok=True)
        # Finalize by request-start windows after clients have drained. A fast
        # client can receive its response just before the proxy records it.
        traces = request_trace.read(work.glob('mount-*.log'))
        for row in phases:
            begin,end=row.pop('_start'),row.pop('_end')
            if traces:
                row['request_trace'] = request_trace.summarize(traces, begin, end)
            row['s3']=summarize([e for e in events if begin<=e['start']<end])
        version = subprocess.check_output([minio, '--version'], text=True).splitlines()[0]
        report = dict(label=args.label, measured_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
            backend='isolated local MinIO', filesystem=filesystem, minio_version=version, minio_sha256=sha256(minio),
            binary_sha256=sha256(binary), seed_helper_sha256=sha256(args.seed_helper) if args.seed_helper and not (args.metadata_updates or args.file_updates) else None, added_round_trip_ms=args.latency_ms,
            settings=dict(clients=[1] if args.directory_entries or args.copy_only else [1,2,4,8],rounds=args.rounds,parallelism=2,s3_requests=8,proxy_connection='close',copy_only=args.copy_only,metadata_cache_seconds=args.metadata_cache_seconds, directory_entries=args.directory_entries, background_entries=args.background_entries, directory_file_bytes=args.directory_file_bytes, metadata_updates=args.metadata_updates, atomic_seed=bool(args.seed_helper) and not (args.metadata_updates or args.file_updates), file_updates=args.file_updates, seed_fsync=args.seed_fsync, update_files=args.update_files),
            verified=verified and not cleanup_errors, cleanup_errors=cleanup_errors, phases=phases)
        (work/'report.json').write_text(json.dumps(report,indent=2)+'\n')
        if not cleanup_errors:
            shutil.rmtree(data)
        print('Sanitized report: '+str(work/'report.json'), flush=True)
        if cleanup_errors:
            raise RuntimeError('Benchmark cleanup failed; inspect report.json')
    return 0 if verified and not cleanup_errors else 1


if __name__ == '__main__':
    raise SystemExit(main())

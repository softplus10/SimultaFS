#!/usr/bin/env python3
"""Measure 1/2/4/8-client namespace contention through an isolated rclone/Drive gateway.

S3_* credentials are read from the environment. A separate loopback gateway only
accesses a UUID test volume; the production gateway and user volumes are untouched.
Raw rclone header logs and its copied OAuth configuration stay in the private
work directory. Only aggregate counts, timings and status codes enter report.json.
"""
import argparse
import collections
import contextlib
import concurrent.futures
import math
import datetime
import http.client
import hashlib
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


def s3_category(target):
    # AWS SDK requests include e.g. ?x-id=GetObject. Classify the URL path.
    path=urllib.parse.urlsplit(target).path
    if path.endswith('/namespace/root'):return 'root'
    if '/namespace/pages/' in path:return 'page'
    if '/namespace/objects/' in path:return 'revision'
    return 'other'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--label', required=True)
    parser.add_argument('--work-dir', required=True)
    parser.add_argument('--bucket', default=os.environ.get('S3_BUCKET', 'simultafs-bucket-1'))
    parser.add_argument('--rclone', default=str(Path.home()/'.local/bin/rclone'))
    parser.add_argument('--drive-config', default=str(Path.home()/'.config/rclone/rclone.conf'))
    parser.add_argument('--drive-remote', default='drive-buckets:')
    args = parser.parse_args()
    os.umask(0o077)
    work = Path(args.work_dir).resolve()
    work.mkdir(mode=0o700, parents=True, exist_ok=False)
    config = work/'rclone.conf'
    shutil.copyfile(args.drive_config, config)
    prefix = 'namespace-contention-'+uuid.uuid4().hex+'/'
    (work/'cleanup.json').write_text(json.dumps(dict(bucket=args.bucket, prefix=prefix)))
    password = work/'password'
    password.write_text(secrets.token_hex(32)+'\n')
    access, secret = os.environ['S3_ACCESS_KEY_ID'], os.environ['S3_SECRET_ACCESS_KEY']
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        gateway_port = sock.getsockname()[1]
    env = os.environ.copy()
    env['RCLONE_AUTH_KEY'] = json.dumps(access+','+secret)
    raw_log = work/'gateway.jsonl'
    console = (work/'gateway-console.log').open('wb')
    gateway = subprocess.Popen([args.rclone, 'serve', 's3', args.drive_remote,
        '--config', str(config), '--addr', f'127.0.0.1:{gateway_port}',
        '--vfs-cache-mode=off', '--disable=!PartialUploads', '--etag-hash=MD5',
        '--force-path-style', '--poll-interval=0', '--dir-cache-time=1m',
        '--dump=headers', '--use-json-log', '--log-file', str(raw_log), '-vv', '--stats=0'],
        env=env, stdout=console, stderr=console)
    events, windows = [], []
    event_lock = threading.Lock()

    class Proxy(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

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
            upstream = http.client.HTTPConnection('127.0.0.1', gateway_port, timeout=300)
            status = 0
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
                    events.append(dict(start=started, method=self.command, status=status,
                                       seconds=time.time()-started, category=s3_category(self.path)))
        do_GET = do_HEAD = do_PUT = do_DELETE = do_POST = do_request

    proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
    proxy.daemon_threads = True
    thread = threading.Thread(target=proxy.serve_forever, daemon=True)
    thread.start()
    client = os.environ.copy()
    client.update(S3_ENDPOINT_URL=f'http://127.0.0.1:{proxy.server_port}',
                  S3_BUCKET=args.bucket, S3_REGION='us-east-1', S3_FORCE_PATH_STYLE='true')
    client.pop('S3_SESSION_TOKEN', None)
    binary = str(Path(args.binary).resolve())
    common = ['--password-file', str(password), '--prefix', prefix,
              '--timeout-seconds', '300', '--parallelism', '2']
    with Path(binary).open('rb') as executable:
        binary_sha256=hashlib.file_digest(executable,'sha256').hexdigest()

    @contextlib.contextmanager
    def phase(name):
        started = time.time()
        try:
            yield
        finally:
            ended = time.time()
            windows.append(dict(name=name, start=started, end=ended, wall_seconds=ended-started))
            print(name+': '+str(round(ended-started, 3))+'s', flush=True)

    success = False
    try:
        for _ in range(200):
            try:
                with socket.create_connection(('127.0.0.1', gateway_port), timeout=.2):
                    break
            except OSError:
                if gateway.poll() is not None:
                    raise RuntimeError('Gateway exited; inspect private logs')
                time.sleep(.05)
        else:
            raise RuntimeError('Gateway timed out')
        with phase('format'):
            subprocess.run([binary, 'format', *common], env=client, check=True)
        mounts, processes, logs = [], [], []
        try:
            with phase('mount_clients'):
                for i in range(8):
                    m=work/f'mount-{i}';m.mkdir();cache=work/f'cache-{i}';cache.mkdir(mode=0o700)
                    log=(work/f'mount-{i}.log').open('wb');logs.append(log)
                    process=subprocess.Popen([binary,'mount',str(m),*common,'--cache-dir',str(cache),
                        '--s3-requests','8','--inode-poll-seconds','3600'],env=client,stdout=log,stderr=log)
                    processes.append(process);mounts.append(m)
                    for _ in range(6000):
                        if os.path.ismount(m):break
                        if process.poll() is not None:raise RuntimeError('mount failed')
                        time.sleep(.05)
                    else:raise RuntimeError('mount timed out')
            with phase('prepare'):
                (mounts[0]/'shared').mkdir()
                for i in range(8):(mounts[0]/f'parent-{i}').mkdir()
            for count in (1,2,4,8):
                for scenario in ('disjoint','same_parent','same_name'):
                    barrier=threading.Barrier(count)
                    def worker(i):
                        parent=f'parent-{i}' if scenario=='disjoint' else 'shared'
                        name=f'{scenario}-{count}-'+('race' if scenario=='same_name' else str(i))
                        barrier.wait();started=time.monotonic()
                        try:(mounts[i]/parent/name).mkdir();outcome='created'
                        except FileExistsError:outcome='exists'
                        except OSError as error:outcome='errno_'+str(error.errno)
                        return dict(client=i,outcome=outcome,seconds=time.monotonic()-started)
                    with phase(f'{scenario}_{count}'):
                        with concurrent.futures.ThreadPoolExecutor(max_workers=count) as pool:
                            outcomes=list(pool.map(worker,range(count)))
                    created=sum(o['outcome']=='created' for o in outcomes)
                    windows[-1]['expected_successes']=1 if scenario=='same_name' else count
                    windows[-1]['verified']=created==windows[-1]['expected_successes'] and all(o['outcome'] in ('created','exists') for o in outcomes)
                    windows[-1]['operations']=outcomes
                    # Each success is checked by a different client. Avoid an
                    # O(N^2) set of duplicate cold stats on the slow Drive backend.
                    for o in outcomes:
                        if o['outcome']!='created':continue
                        i=o['client'];observer=mounts[(i+1)%count]
                        parent=f'parent-{i}' if scenario=='disjoint' else 'shared'
                        name=f'{scenario}-{count}-'+('race' if scenario=='same_name' else str(i))
                        assert (observer/parent/name).is_dir()
                    time.sleep(1.1)
                    shared_names=set(os.listdir(mounts[0]/'shared'))
                    assert (mounts[0]/'shared').stat().st_nlink==2+len(shared_names)
            # Every independent client must agree on the final shared directory.
            for m in mounts:
                assert set(os.listdir(m/'shared'))==shared_names
                assert (m/'shared').stat().st_nlink==2+len(shared_names)
        finally:
            for m,process in zip(mounts,processes):
                if os.path.ismount(m):subprocess.run(['fusermount3','-u',str(m)],check=True)
                else:process.terminate()
                assert process.wait(timeout=300)==0
            for log in logs:log.close()
        success = True
    finally:
        proxy.shutdown()
        proxy.server_close()
        thread.join(timeout=10)
        gateway.terminate()
        gateway.wait(timeout=120)
        console.close()
        drive = drive_events(raw_log)
        report = dict(label=args.label, clients=[1,2,4,8], binary_sha256=binary_sha256, verified=success and all(w.get('verified',True) for w in windows),
                      drive_latency_scope='HTTP request to response headers; summed overlapping requests are not wall time',
                      phases=[])
        for window in windows:
            selected = lambda rows: [r for r in rows if window['start'] <= r['start'] < window['end']]
            operations=window.get('operations',[])
            durations=sorted(o['seconds'] for o in operations)
            report['phases'].append(dict(name=window['name'], wall_seconds=round(window['wall_seconds'], 6),
                operations=operations, successful_ops_s=round(sum(o['outcome']=='created' for o in operations)/window['wall_seconds'],4), s3_root=aggregate([e for e in selected(events) if e.get('category')=='root']), verified=window.get('verified',True), expected_successes=window.get('expected_successes'), throughput_ops_s=round(len(operations)/window['wall_seconds'],4),
                latency_seconds={str(q):durations[max(0,math.ceil(q*len(durations))-1)] for q in (.5,.95)} if durations else {},
                s3=aggregate(selected(events)),
                drive=aggregate([r for r in selected(drive) if r['category'] != 'other'])))
        (work/'report.json').write_text(json.dumps(report, indent=2)+'\n')
        if success:
            subprocess.run([args.rclone, 'purge', args.drive_remote+args.bucket+'/'+prefix,
                            '--config', str(config), '--log-level=ERROR'], check=True)
            password.unlink()
            config.unlink()
        print('Sanitized aggregate report: '+str(work/'report.json'), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

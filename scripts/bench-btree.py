#!/usr/bin/env python3
"""Compare tree implementations on fresh loopback MinIO volumes; never uses Drive.

Build the identical examples/btree_bench.rs harness against each implementation.
Candidates are interleaved and every run gets a new server, bucket and prefix.
"""
import argparse
import hashlib
import http.client
import http.server
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request
import urllib.parse
import uuid

spec=importlib.util.spec_from_file_location('minio_profiler',Path(__file__).with_name('bench-namespace-minio.py'))
profiler=importlib.util.module_from_spec(spec)
spec.loader.exec_module(profiler)

def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        return sock.getsockname()[1]

def run(binary,minio,work,items,data_parent):
    work.mkdir(mode=0o700)
    data=Path(tempfile.mkdtemp(prefix='simultafs-btree-',dir=data_parent))
    upstream_port,console_port=free_port(),free_port()
    while console_port==upstream_port:
        console_port=free_port()
    env=os.environ.copy()
    env.update(MINIO_ROOT_USER='bench-'+secrets.token_hex(6),MINIO_ROOT_PASSWORD=secrets.token_urlsafe(32),MINIO_BROWSER='off')
    env.update(S3_ACCESS_KEY_ID=env['MINIO_ROOT_USER'],S3_SECRET_ACCESS_KEY=env['MINIO_ROOT_PASSWORD'],S3_BUCKET='btree-benchmark',S3_REGION='us-east-1',S3_FORCE_PATH_STYLE='true')
    env.pop('S3_SESSION_TOKEN',None)
    events=[]
    lock=threading.Lock()
    class Proxy(http.server.BaseHTTPRequestHandler):
        protocol_version='HTTP/1.1'
        def log_message(self,*_):
            pass
        def setup(self):
            super().setup()
            self.connection.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
        def forward(self):
            started=time.time_ns()//1000
            body=b''
            if self.headers.get('Content-Length'):
                body=self.rfile.read(int(self.headers['Content-Length']))
            elif self.headers.get('Transfer-Encoding','').lower()=='chunked':
                parts=[]
                while True:
                    line=self.rfile.readline()
                    parts.append(line)
                    size=int(line.split(b';',1)[0],16)
                    if size:
                        parts.append(self.rfile.read(size+2))
                    else:
                        while True:
                            trailer=self.rfile.readline()
                            parts.append(trailer)
                            if trailer==b'\r\n':
                                break
                        break
                body=b''.join(parts)
            connection=http.client.HTTPConnection('127.0.0.1',upstream_port,timeout=120)
            try:
                connection.request(self.command,self.path,body=body,headers=dict(self.headers))
                response=connection.getresponse()
                payload=response.read()
                path=urllib.parse.urlsplit(self.path).path
                category='pack' if '/packs/' in path else profiler.helpers.s3_category(self.path)
                with lock:
                    events.append(dict(start_us=started,method=self.command,status=response.status,seconds=(time.time_ns()//1000-started)/1e6,category=category,client=0,response_bytes=len(payload),upload_bytes=len(body) if self.command=='PUT' else 0))
                self.send_response(response.status)
                for key,value in response.getheaders():
                    if key.lower() not in ('transfer-encoding','connection','content-length'):
                        self.send_header(key,value)
                self.send_header('Content-Length',str(len(payload)))
                self.send_header('Connection','close')
                self.end_headers()
                if self.command!='HEAD':
                    self.wfile.write(payload)
                self.close_connection=True
            finally:
                connection.close()
        do_GET=do_PUT=do_HEAD=do_DELETE=do_POST=forward
    log=(work/'minio.log').open('wb')
    server=subprocess.Popen([minio,'server',str(data),'--address',f'127.0.0.1:{upstream_port}','--console-address',f'127.0.0.1:{console_port}','--quiet'],env=env,stdout=log,stderr=log)
    proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy)
    thread=threading.Thread(target=proxy.serve_forever,daemon=True)
    thread.start()
    child=None
    peak_rss=0
    try:
        deadline=time.monotonic()+30
        while True:
            try:
                with urllib.request.urlopen(f'http://127.0.0.1:{upstream_port}/minio/health/ready',timeout=1):
                    break
            except OSError:
                if server.poll() is not None or time.monotonic()>deadline:
                    raise RuntimeError(f'MinIO startup failed; inspect {work}/minio.log')
                time.sleep(.1)
        env['S3_ENDPOINT_URL']=f'http://127.0.0.1:{proxy.server_port}'
        child=subprocess.Popen([binary,'btree-benchmark-'+uuid.uuid4().hex+'/',str(work/'cache'),str(items)],env=env,stdout=subprocess.PIPE,stderr=(work/'client.log').open('wb'),text=True)
        def sample():
            nonlocal peak_rss
            while child.poll() is None:
                try:
                    for line in Path(f'/proc/{child.pid}/status').read_text().splitlines():
                        if line.startswith('VmRSS:'):
                            peak_rss=max(peak_rss,int(line.split()[1])*1024)
                except FileNotFoundError:
                    pass
                time.sleep(.01)
        sampler=threading.Thread(target=sample,daemon=True)
        sampler.start()
        output,_=child.communicate(timeout=1200)
        sampler.join()
        (work/'phases.jsonl').write_text(output)
        if child.returncode:
            raise RuntimeError(f'Benchmark exited {child.returncode}; inspect {work}/client.log')
        rows=[json.loads(line) for line in output.splitlines()]
        if not rows or rows[-1]!={'verified':True}:
            raise RuntimeError('Benchmark did not verify results')
        phases=[]
        for row in rows[:-1]:
            selected=[e for e in events if row['start_us']<=e['start_us']<row['end_us']]
            phases.append({**row,'s3':profiler.summarize(selected)})
        # Include the untimed open as well, so a larger bootstrap page cannot
        # appear to save requests merely by warming the subsequent list.
        by_name={row['phase']:row for row in rows[:-1]}
        start=by_name['directory_delete']['end_us']
        end=by_name['directory_cold_list']['end_us']
        selected=[e for e in events if start<=e['start_us']<end]
        reopen=dict(phase='directory_reopen_and_list',seconds=(end-start)/1e6,
            operations=by_name['directory_cold_list']['operations'],
            scope='Writer list verification, new Volume::open including password derivation, then first directory list.',
            s3=profiler.summarize(selected))
        return dict(phases=phases,compound_phases=[reopen],verified=True,peak_rss_bytes=peak_rss)
    finally:
        if child and child.poll() is None:
            child.kill()
            child.wait()
        proxy.shutdown()
        proxy.server_close()
        thread.join()
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
        log.close()
        shutil.rmtree(data)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--candidate',action='append',required=True,help='label=/absolute/path/to/btree_bench')
    parser.add_argument('--minio',required=True)
    parser.add_argument('--work-dir',required=True)
    parser.add_argument('--rounds',type=int,default=3)
    parser.add_argument('--items',type=int,default=1000)
    parser.add_argument('--data-parent',default='/dev/shm')
    args=parser.parse_args()
    if not 1<=args.rounds<=10 or not 256<=args.items<=10000:
        parser.error('rounds 1..10, items 256..10000')
    work=Path(args.work_dir).resolve()
    work.mkdir(mode=0o700,parents=True,exist_ok=False)
    candidates=[(label,str(Path(path).resolve())) for label,path in (item.split('=',1) for item in args.candidate)]
    if len({label for label,_ in candidates})!=len(candidates) or any(not re.fullmatch(r'[A-Za-z0-9_-]{1,32}',label) for label,_ in candidates):
        parser.error('candidate labels must be unique ASCII names')
    report=dict(items=args.items,rounds=args.rounds,profile='dev, opt-level=0, debug assertions enabled',machine=platform.platform(),data_parent=str(Path(args.data_parent).resolve()),minio_sha256=hashlib.file_digest(Path(args.minio).open('rb'),'sha256').hexdigest(),harness_sha256=hashlib.file_digest(Path(__file__).parents[1].joinpath('examples/btree_bench.rs').open('rb'),'sha256').hexdigest(),candidates={label:dict(binary_sha256=hashlib.file_digest(Path(path).open('rb'),'sha256').hexdigest()) for label,path in candidates},runs=[])
    for round_index in range(args.rounds):
        for label,binary in (candidates if round_index%2==0 else list(reversed(candidates))):
            result=run(binary,str(Path(args.minio).resolve()),work/f'{label}-{round_index+1}',args.items,args.data_parent)
            report['runs'].append(dict(label=label,round=round_index+1,**result))
            (work/'results.json').write_text(json.dumps(report,indent=2)+'\n')
            summaries=[f"{phase['phase']}={phase['seconds']:.3f}s/{phase['s3']['requests']} requests" for phase in result['phases']]
            print(f'{label} round {round_index+1}: verified, '+', '.join(summaries),flush=True)
    print(work/'results.json')

if __name__=='__main__':
    main()

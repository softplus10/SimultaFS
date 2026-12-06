#!/usr/bin/env python3
"""Two-client directory/metadata freshness regressions against a disposable prefix.

Requires S3_* credentials and Linux FUSE. Never accesses an existing volume.
The result records the unique prefix for explicit cleanup after both unmounts.
"""
import argparse
import concurrent.futures
import errno
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import uuid

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--binary', required=True)
p.add_argument('--work-dir', required=True)
a = p.parse_args()
os.umask(0o077)
work = Path(a.work_dir).resolve()
work.mkdir(mode=0o700, parents=True, exist_ok=False)
password = work/'password'
password.write_text(secrets.token_hex(32)+'\n')
prefix = 'directory-consistency-'+uuid.uuid4().hex+'/'
(work/'cleanup.json').write_text(json.dumps(dict(prefix=prefix, bucket=os.environ['S3_BUCKET'])))
binary = str(Path(a.binary).resolve())
common = ['--prefix', prefix, '--password-file', str(password),
          '--timeout-seconds', '300', '--parallelism', '2']
subprocess.run([binary, 'format', *common], check=True)
mounts, processes, logs = [], [], []


def mkdir_with_contention_retry(path):
    for _ in range(30):
        try:
            path.mkdir()
            return True
        except FileExistsError:
            return False
        except OSError as error:
            if error.errno != errno.EAGAIN:
                raise
            time.sleep(.25)
    raise RuntimeError('Directory contention retry budget exhausted')


try:
    for number in range(2):
        mount, cache = work/f'mount-{number}', work/f'cache-{number}'
        mount.mkdir()
        cache.mkdir(mode=0o700)
        log = (work/f'client-{number}.log').open('wb')
        logs.append(log)
        process = subprocess.Popen([binary, 'mount', str(mount), *common,
            '--cache-dir', str(cache), '--s3-requests', '8'], stdout=log, stderr=log)
        mounts.append(mount)
        processes.append(process)
        for _ in range(6000):
            if os.path.ismount(mount):
                break
            if process.poll() is not None:
                raise RuntimeError('Mount failed; inspect private log')
            time.sleep(.05)
        else:
            raise RuntimeError('Mount timed out')
    first, second = mounts
    (first/'shared').mkdir()
    assert list((second/'shared').iterdir()) == []  # Prime the other client's metadata cache.
    with (first/'shared/data').open('wb') as file:
        file.write(b'old')
        file.flush()
        os.fsync(file.fileno())
    time.sleep(1.1)
    assert (second/'shared/data').read_bytes() == b'old'
    with (first/'shared/data').open('wb') as file:
        file.write(b'new contents from another client')
        file.flush()
        os.fsync(file.fileno())
    time.sleep(1.1)
    assert (second/'shared/data').read_bytes() == b'new contents from another client'
    assert (second/'shared/data').stat().st_size == 32
    print('Cross-client creation, content and attribute refresh passed', flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        assert all(pool.map(mkdir_with_contention_retry,
                            (first/'shared/left', second/'shared/right')))
        outcomes = list(pool.map(mkdir_with_contention_retry,
                                 (first/'shared/same', second/'shared/same')))
    assert sum(outcomes) == 1
    time.sleep(1.1)
    assert {x.name for x in (second/'shared').iterdir()} == {'data', 'left', 'right', 'same'}
    assert (second/'shared').stat().st_nlink == 5
    print('Disjoint mkdir and same-name races passed with one published winner', flush=True)
    (first/'shared/data').rename(first/'shared/renamed')
    time.sleep(1.1)
    assert not (second/'shared/data').exists()
    assert (second/'shared/renamed').read_bytes() == b'new contents from another client'
    (first/'shared/renamed').unlink()
    time.sleep(1.1)
    assert not (second/'shared/renamed').exists()
    print('Cross-client file rename and cached deletion passed', flush=True)
    (first/'shared/left/nested').mkdir()
    (first/'shared/left').rename(first/'shared/right/moved')
    time.sleep(1.1)
    assert not (second/'shared/left').exists()
    assert (second/'shared/right/moved/nested').is_dir()
    assert (second/'shared').stat().st_nlink == 4
    assert (second/'shared/right').stat().st_nlink == 3
    (first/'shared/right/moved/nested').rmdir()
    (first/'shared/right/moved').rmdir()
    time.sleep(1.1)
    assert not (second/'shared/right/moved').exists()
    assert (second/'shared/right').stat().st_nlink == 2
    print('Cross-directory directory rename and rmdir preserve topology and nlink', flush=True)
    (work/'result.json').write_text(json.dumps(dict(verified=True, prefix=prefix,
        clients=2, creation_refresh=True, content_refresh=True, same_name_one_winner=True,
        disjoint_mkdir=True, nlink=True, file_rename_refresh=True, deletion_refresh=True, cross_directory_rename=True, rmdir=True), indent=2)+'\n')
finally:
    for mount, process in zip(mounts, processes):
        if os.path.ismount(mount):
            subprocess.run(['fusermount3', '-u', str(mount)], check=True)
        elif process.poll() is None:
            process.terminate()
        process.wait(timeout=300)
    for log in logs:
        log.close()
    password.unlink()

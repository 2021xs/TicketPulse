"""Owned Binlog/ES runtime helpers. Legacy NATS assets retained for rollback only."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import subprocess
import sys
import tarfile
import time
import urllib.request
from runtime import mysql_distribution as local
ROOT = Path(__file__).resolve().parents[2]
STATE = ROOT / '.local' / 'm2-runtime.json'
RUNTIME = ROOT / '.local' / 'search'
PACKAGES = {'nats': ('nats-server-v2.15.2-darwin-arm64', 'https://github.com/nats-io/nats-server/releases/download/v2.15.2/nats-server-v2.15.2-darwin-arm64.tar.gz', 'sha256', 'cbd2219d01502c38733485ac684269da585ee479fa3b1377264beecdefdf9e9d'), 'es': ('elasticsearch-8.17.5', 'https://artifacts.elastic.co/downloads/elasticsearch/elasticsearch-8.17.5-darwin-aarch64.tar.gz', 'sha512', '4ec9e41d8ebacba0af3f410420f525ae27971fca90e3c8742dc0f322f9e5bbfe4c7a96041330652916ecdf16fdc261bb1808b1412df1181232c52574a9bf9856')}
PORTS = {'nats': 14222, 'es': 19200}

def occupied(port):
    with socket.socket() as sock:
        return sock.connect_ex(('127.0.0.1', port)) == 0

def download(url, partial):
    with urllib.request.urlopen(urllib.request.Request(url, method='HEAD'), timeout=30) as response:
        size = int(response.headers['Content-Length'])
        ranges = response.headers.get('Accept-Ranges') == 'bytes'
    if not ranges:
        urllib.request.urlretrieve(url, partial)
        return
    prefix = partial.stat().st_size if partial.exists() else 0
    if prefix > size:
        raise RuntimeError('Partial archive exceeds package size')
    parts = partial.parent / (partial.name + '-parts')
    parts.mkdir(exist_ok=True)
    chunks = [(start, min(start + 4 * 1024 * 1024, size)) for start in range(prefix, size, 4 * 1024 * 1024)]

    def fetch(chunk):
        (start, end) = chunk
        path = parts / str(start)
        if path.exists() and path.stat().st_size == end - start:
            return
        request = urllib.request.Request(url, headers={'Range': 'bytes=' + str(start) + '-' + str(end - 1)})
        for attempt in range(4):
            try:
                with urllib.request.urlopen(request, timeout=45) as source, path.open('wb') as out:
                    if source.status != 206 or source.headers.get('Content-Range') != 'bytes ' + str(start) + '-' + str(end - 1) + '/' + str(size):
                        raise RuntimeError('Download range differs from request')
                    while True:
                        block = source.read(1024 * 1024)
                        if not block:
                            break
                        out.write(block)
                if path.stat().st_size != end - start:
                    raise RuntimeError('Incomplete download range')
                return
            except OSError:
                if attempt == 3:
                    raise
                time.sleep(1)
    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(fetch, chunks))
    with partial.open('ab') as out:
        for (start, end) in chunks:
            path = parts / str(start)
            with path.open('rb') as source:
                while True:
                    block = source.read(1024 * 1024)
                    if not block:
                        break
                    out.write(block)
            path.unlink()
    parts.rmdir()

def install(kind):
    (name, url, algorithm, expected) = PACKAGES[kind]
    dest = RUNTIME / name
    stamp = dest / '.ticketpulse-package'
    if stamp.is_file() and stamp.read_text().strip() == expected:
        return
    if dest.exists():
        raise RuntimeError('Unverified distribution directory exists: ' + name)
    archive = RUNTIME / (name + '.tar.gz')
    if not archive.is_file():
        print('Downloading ' + name, flush=True)
        partial = archive.with_suffix('.partial')
        download(url, partial)
        partial.rename(archive)
    digest = hashlib.new(algorithm)
    with archive.open('rb') as source:
        for block in iter(lambda : source.read(1024 * 1024), b''):
            digest.update(block)
    if digest.hexdigest() != expected:
        raise RuntimeError('Package checksum mismatch: ' + name)
    with tarfile.open(archive) as package:
        for member in package.getmembers():
            target = (RUNTIME / member.name).resolve()
            if not target.is_relative_to(dest.resolve()):
                raise RuntimeError('Unsafe package path')
            if member.issym() or member.islnk():
                base = target.parent if member.issym() else RUNTIME
                if not (base / member.linkname).resolve().is_relative_to(dest.resolve()):
                    raise RuntimeError('Unsafe package link')
            elif not member.isdir() and (not member.isfile()):
                raise RuntimeError('Unsupported package member')
        package.extractall(RUNTIME)
    stamp.write_text(expected + chr(10))

def state():
    value = json.loads(STATE.read_text())
    owner = local.marker()
    local.verify(owner)
    if value.get('project') != str(ROOT) or value.get('server_uuid') != owner['server_uuid']:
        raise RuntimeError('Search runtime ownership mismatch')
    return value

def start_component(kind, value):
    if occupied(PORTS[kind]):
        pid = value['pids'].get(kind)
        if not pid or not owns_process(pid, kind):
            raise RuntimeError('Component port is occupied by an unowned process: ' + kind)
        return
    if kind == 'nats':
        command = [str(RUNTIME / PACKAGES[kind][0] / 'nats-server'), '-c', str(RUNTIME / 'nats.conf')]
    else:
        command = [str(RUNTIME / PACKAGES[kind][0] / 'bin/elasticsearch')]
    env = os.environ.copy()
    if kind == 'es':
        env['ES_JAVA_OPTS'] = '-Xms512m -Xmx512m'
    with (RUNTIME / (kind + '.log')).open('a') as log:
        child = subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    value['pids'][kind] = child.pid
    local.private_file(STATE, json.dumps(value, indent=2))
    for _ in range(300):
        if child.poll() is not None:
            raise RuntimeError(kind + ' exited; inspect .local/search/' + kind + '.log')
        try:
            url = 'http://127.0.0.1:18222/healthz' if kind == 'nats' else 'http://127.0.0.1:19200/_cluster/health?wait_for_status=yellow&timeout=1s'
            with urllib.request.urlopen(url, timeout=2) as response:
                if response.status == 200:
                    print(kind + ' ready on 127.0.0.1:' + str(PORTS[kind]), flush=True)
                    return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(kind + ' did not become ready within the startup deadline')

def owns_process(pid, kind):
    try:
        cwd = subprocess.check_output(['lsof', '-a', '-p', str(pid), '-d', 'cwd', '-Fn'], text=True)
        command = subprocess.check_output(['ps', '-p', str(pid), '-o', 'command='], text=True)
        directory = RUNTIME / PACKAGES[kind][0]
        directories = {'n' + str(ROOT), 'n' + str(directory)}
        return bool(directories.intersection(cwd.splitlines())) and str(directory) in command
    except subprocess.CalledProcessError:
        return False

def start():
    value = state()
    for kind in ['es']:
        start_component(kind, value)

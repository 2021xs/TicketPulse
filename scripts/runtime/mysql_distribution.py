"""Own one isolated MySQL instance. Never use machine-wide defaults or existing databases."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tarfile
import time
import urllib.request
from datetime import datetime, timezone
ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / '.local'
VERSION = '8.4.5'
ARCHIVE_SHA256 = 'b0d73b0c1f70b77f6cb3fe0e8373d50fa20ce436512545c9d14bb88c1bba8eba'
DIST = LOCAL / f'mysql-{VERSION}-macos15-arm64'
ARCHIVE = LOCAL / f'mysql-{VERSION}-macos15-arm64.tar.gz'
URL = f'https://cdn.mysql.com/archives/mysql-8.4/{ARCHIVE.name}'
DATA = LOCAL / 'mysql-data'
MARKER = LOCAL / 'instance.json'
ADMIN = LOCAL / 'mysql-admin.cnf'
PORT = 33306
SOCKET = str(LOCAL / 'mysql.sock')

def private_file(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 384)
    with os.fdopen(fd, 'w') as output:
        output.write(value)

def install():
    if (DIST / 'bin/mysqld').is_file():
        return
    if sys.platform != 'darwin' or os.uname().machine != 'arm64':
        raise RuntimeError('This local helper targets macOS arm64; use compose.yaml on other platforms')
    if not ARCHIVE.is_file():
        print('Downloading official MySQL Community Server', flush=True)
        temporary = ARCHIVE.with_suffix('.partial')
        urllib.request.urlretrieve(URL, temporary)
        temporary.rename(ARCHIVE)
    if DIST.exists():
        raise RuntimeError('MySQL distribution directory already contains data; refusing to overwrite')
    digest = hashlib.sha256()
    with ARCHIVE.open('rb') as source:
        for block in iter(lambda : source.read(1024 * 1024), b''):
            digest.update(block)
    if digest.hexdigest() != ARCHIVE_SHA256:
        raise RuntimeError('MySQL archive checksum differs from the verified M1-01 package')
    with tarfile.open(ARCHIVE) as archive:
        for item in archive.getmembers():
            target = (LOCAL / item.name).resolve()
            if not target.is_relative_to(DIST.resolve()):
                raise RuntimeError('Unsafe archive path')
            if item.issym() or item.islnk():
                link_root = target.parent if item.issym() else LOCAL
                if not (link_root / item.linkname).resolve().is_relative_to(DIST.resolve()):
                    raise RuntimeError('Unsafe archive link')
            elif not item.isdir() and (not item.isfile()):
                raise RuntimeError('Unsupported archive member')
        archive.extractall(LOCAL)

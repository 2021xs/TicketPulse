"""Verified native ClickHouse plus existing owned MySQL/NATS/ES. Never reset business data."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import zipfile
from runtime import mysql_distribution as local
from runtime import es_distribution as search
from runtime import kafka_distribution as kafka
ROOT = Path(__file__).resolve().parents[2]
RUNTIME = ROOT / '.local/analytics'
STATE = RUNTIME / 'instance.json'
VERSION = '26.10.2.103'
CHECKSUM = '992a893f01bba4419a50b50d2ce4557e9e0c2f9f7f3ae344dd5a4361cb81ba88'
URL = 'https://github.com/ClickHouse/ClickHouse/releases/download/v' + VERSION + '-stable/clickhouse-macos-aarch64.zip'
BINARY = RUNTIME / 'clickhouse'
PORT = 18123

def install():
    if sys.platform != 'darwin' or os.uname().machine != 'arm64':
        raise RuntimeError('Native helper supports macOS arm64; set ClickHouse endpoint for other environments')
    RUNTIME.mkdir(parents=True, exist_ok=True)
    archive = RUNTIME / ('clickhouse-' + VERSION + '-macos-arm64.zip')
    if not archive.exists():
        print('Downloading official ClickHouse ' + VERSION, flush=True)
        search.download(URL, archive.with_suffix('.partial'))
        archive.with_suffix('.partial').rename(archive)
    digest = hashlib.sha256()
    with archive.open('rb') as source:
        for block in iter(lambda : source.read(1024 * 1024), b''):
            digest.update(block)
    if digest.hexdigest() != CHECKSUM:
        raise RuntimeError('ClickHouse archive differs from pinned Homebrew release checksum')
    if not BINARY.exists():
        with zipfile.ZipFile(archive) as package:
            if package.namelist() != ['clickhouse']:
                raise RuntimeError('Unexpected native archive content')
            package.extractall(RUNTIME)
        BINARY.chmod(493)
    print('Verified native ClickHouse ' + VERSION, flush=True)

"""Owned M5-only ClickHouse 18124/19002. Never changes the existing 18123 server."""
import argparse
import datetime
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
from runtime import ck_distribution as source
from runtime import mysql_distribution as local
ROOT = Path(__file__).resolve().parents[2]
RUNTIME = ROOT / '.local/m5-clickhouse'
STATE = RUNTIME / 'instance.json'
CONFIG = RUNTIME / 'config.xml'
BINARY = source.BINARY
PORT = 18124
NATIVE_PORT = 19002
OUTPUT = ROOT / 'artifacts/m5-01/environment/independent-clickhouse'

def server_pid(pid):
    if not isinstance(pid, int) or pid < 1:
        return None
    try:
        cwd = subprocess.check_output(['lsof', '-a', '-p', str(pid), '-d', 'cwd', '-Fn'], text=True, timeout=2)
        command = subprocess.check_output(['ps', '-p', str(pid), '-o', 'command='], text=True, timeout=2)
        if 'n' + str(ROOT) not in cwd.splitlines():
            return None
        if str(BINARY) + ' server' in command and '--config-file=' + str(CONFIG) in command:
            return pid
        if not command.strip().startswith('clickhouse-watchdog'):
            return None
        executable = subprocess.check_output(['lsof', '-a', '-p', str(pid), '-d', 'txt', '-Fn'], text=True, timeout=2)
        if 'n' + str(BINARY) not in executable.splitlines():
            return None
        children = subprocess.check_output(['pgrep', '-P', str(pid)], text=True, timeout=2).split()
        for child in children:
            found = server_pid(int(child))
            if found:
                return found
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError):
        return None
    return None

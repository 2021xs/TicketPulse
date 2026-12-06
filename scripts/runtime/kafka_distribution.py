"""Owned Apache Kafka 4.4.0 KRaft broker; keeps both Kafka and MySQL data."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tarfile
import time
import urllib.request
from runtime import mysql_distribution as local
from runtime import es_distribution as legacy
ROOT = Path(__file__).resolve().parents[2]
RUNTIME = ROOT / '.local/kafka'
STATE = RUNTIME / 'instance.json'
KAFKA = RUNTIME / 'kafka_2.13-4.4.0'
JAVA = RUNTIME / 'jdk-21.0.13+9/Contents/Home'
PORT = 19092
PACKAGES = [('kafka_2.13-4.4.0.tgz', 'https://downloads.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz', 'sha512', 'f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb', KAFKA), ('OpenJDK21U-jdk_aarch64_mac_hotspot_21.0.13_9.tar.gz', 'https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13%2B9/OpenJDK21U-jdk_aarch64_mac_hotspot_21.0.13_9.tar.gz', 'sha256', 'bf036b35b071bfb2f54f2c0af8ee8d88afa95ee6eb3dce02c0f94cfc2524d04a', JAVA)]

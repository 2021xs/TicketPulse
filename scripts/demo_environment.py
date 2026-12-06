#!/usr/bin/env python3
"""Prepare pinned local component archives; never initializes old demo resources."""
import argparse,json,os,subprocess,sys,tarfile,re
from pathlib import Path
from runtime import native
ROOT=Path(__file__).resolve().parents[1]
def packages():
    """Install immutable native distributions only; never call demo setup."""
    (ROOT / '.local').mkdir(exist_ok=True)
    native.distribution_mysql.install()
    native.distribution_es.RUNTIME.mkdir(parents=True, exist_ok=True)
    native.distribution_es.install('es')
    native.distribution_ck.source.install()
    kafka = native.distribution_kafka
    kafka.RUNTIME.mkdir(parents=True, exist_ok=True)
    for (name, url, algorithm, expected, directory) in kafka.PACKAGES:
        archive = kafka.RUNTIME / name
        if not archive.exists():
            temporary = archive.with_suffix('.partial')
            native.distribution_es.download(url, temporary)
            temporary.rename(archive)
        if native.sha(archive, algorithm) != expected:
            raise RuntimeError('Pinned distribution checksum differs')
        if directory.exists():
            continue
        with tarfile.open(archive) as package:
            for entry in package.getmembers():
                if not (kafka.RUNTIME / entry.name).resolve().is_relative_to(kafka.RUNTIME.resolve()):
                    raise RuntimeError('Archive path escapes distribution directory')
                if entry.issym() or entry.islnk():
                    base = (kafka.RUNTIME / entry.name).parent if entry.issym() else kafka.RUNTIME
                    if not (base / entry.linkname).resolve().is_relative_to(kafka.RUNTIME.resolve()):
                        raise RuntimeError('Archive link escapes distribution directory')
            package.extractall(kafka.RUNTIME)
    print(json.dumps({'state': 'PINNED_DISTRIBUTIONS_READY', 'service_setup_called': False}))

if __name__=="__main__":
 parser=argparse.ArgumentParser();parser.add_argument("mode",choices=["packages"]);parser.parse_args();packages()

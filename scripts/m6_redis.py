#!/usr/bin/env python3
"""Owned single Redis for bounded M6 experiments, never machine-wide Redis."""
import argparse, hashlib, json, os, signal, socket, subprocess, time, tarfile, urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
R=ROOT/'.local/m6-final/redis'
BIN=ROOT/'.local/m6-final/redis-release/redis-7.4.7/src/redis-server'
PORT=16381
ARCHIVE_SHA='3242fbfc54753f594990f89db5c9660c2732582422ff1e8d8237c93bb6b0fd6d'
def packages():
 release=BIN.parents[2];release.mkdir(parents=True,exist_ok=True)
 archive=release/'redis-7.4.7.tar.gz'
 if not archive.exists():
  url='https://codeload.github.com/redis/redis/tar.gz/refs/tags/7.4.7'
  temporary=release/'redis-7.4.7.download'
  if temporary.exists():raise RuntimeError('Incomplete Redis archive exists; inspect before retry')
  with urllib.request.urlopen(url,timeout=60) as response,temporary.open('xb') as output:
   size=0
   while True:
    chunk=response.read(1<<20)
    if not chunk:break
    size+=len(chunk)
    if size>32<<20:raise RuntimeError('Redis source exceeds finite download bound')
    output.write(chunk)
  if hashlib.sha256(temporary.read_bytes()).hexdigest()!=ARCHIVE_SHA:raise RuntimeError('Redis source archive checksum differs')
  temporary.rename(archive)
 if hashlib.sha256(archive.read_bytes()).hexdigest()!=ARCHIVE_SHA:raise RuntimeError('Redis pinned archive differs')
 source=release/'redis-7.4.7'
 if not source.exists():
  with tarfile.open(archive) as f:
   for entry in f.getmembers():
    p=Path(entry.name)
    if p.is_absolute() or '..' in p.parts or not p.parts or p.parts[0]!='redis-7.4.7' or entry.issym() or entry.islnk():raise RuntimeError('Unsafe Redis archive entry')
   f.extractall(release)
 if not BIN.exists():
  with (release/'build.log').open('a') as log:subprocess.run(['make','-j2','BUILD_TLS=no','MALLOC=libc'],cwd=source,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=300)
 version=subprocess.check_output([str(BIN),'--version'],text=True).strip()
 if 'v=7.4.7' not in version:raise RuntimeError('Redis binary version differs')
 print(json.dumps({'state':'PINNED','source_sha256':ARCHIVE_SHA,'binary':str(BIN.relative_to(ROOT)),'version':version}))
def occupied():
 with socket.socket() as s:return s.connect_ex(('127.0.0.1',PORT))==0
def owned():
 v=json.loads((R/'owner.json').read_text());pid=v['pid']
 if v['port']!=PORT or v['directory']!=str(R):raise RuntimeError('Redis ownership differs')
 cmd=subprocess.check_output(['ps','-p',str(pid),'-o','command='],text=True)
 cwd=subprocess.check_output(['lsof','-a','-p',str(pid),'-d','cwd','-Fn'],text=True)
 if 'redis-server' not in cmd or 'n'+str(R) not in cwd.splitlines():raise RuntimeError('Redis process differs')
 return v
def start():
 if occupied():raise RuntimeError('Redis endpoint occupied; no takeover')
 archive=ROOT/'.local/m6-final/redis-release/redis-7.4.7.tar.gz'
 if hashlib.sha256(archive.read_bytes()).hexdigest()!=ARCHIVE_SHA:raise RuntimeError('Redis pinned source differs')
 R.mkdir(parents=True,exist_ok=True)
 config=R/'redis.conf'
 config.write_text('bind 127.0.0.1\nprotected-mode yes\nport '+str(PORT)+'\ndir '+str(R)+'\nsave ""\nappendonly no\nmaxmemory 32mb\nmaxmemory-policy noeviction\nlogfile '+str(R/'redis.log')+'\n')
 with (R/'launch.log').open('a') as f:p=subprocess.Popen([str(BIN),str(config)],cwd=R,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
 (R/'owner.json').write_text(json.dumps({'pid':p.pid,'port':PORT,'directory':str(R),'source_sha256':ARCHIVE_SHA,'started':time.time()},indent=2))
 for _ in range(100):
  if p.poll() is not None:raise RuntimeError('Redis exited')
  if occupied():print(json.dumps({'state':'READY','port':PORT,'pid':p.pid}));return
  time.sleep(.05)
 raise RuntimeError('Redis startup timeout')
def stop():
 v=owned();os.kill(v['pid'],signal.SIGTERM)
 for _ in range(100):
  try:os.kill(v['pid'],0)
  except ProcessLookupError:print(json.dumps({'state':'STOPPED','pid':v['pid']}));return
  time.sleep(.05)
 raise RuntimeError('Redis process did not exit')
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('mode',choices=['packages','start','stop','verify']);a=p.parse_args()
 if a.mode=='packages':packages()
 elif a.mode=='start':start()
 elif a.mode=='stop':stop()
 else:print(json.dumps(owned()))

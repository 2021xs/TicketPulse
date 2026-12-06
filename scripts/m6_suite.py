#!/usr/bin/env python3
"""Run pinned M6 checks against owned resources and retain every command/log."""
import argparse, datetime, hashlib, json, os, subprocess, tarfile
from pathlib import Path
import m6_environment as runtime
ROOT=runtime.ROOT

def main():
 p=argparse.ArgumentParser();p.add_argument('mode',choices=['build','m6','experiment','regression','switch','static']);a=p.parse_args()
 env=runtime.environment();env['TICKETPULSE_REDIS_ADDR']='127.0.0.1:16381'
 tag=datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')+'-'+a.mode
 output=runtime.OUT/'runs'/tag;output.mkdir(parents=True)
 for key in ['TICKETPULSE_M6_EVIDENCE_DIR','TICKETPULSE_M4_EVIDENCE_DIR','TICKETPULSE_M503_EVIDENCE_DIR','TICKETPULSE_M504_EVIDENCE_DIR','TICKETPULSE_M403B_EVIDENCE_DIR','TICKETPULSE_M403C1_EVIDENCE_DIR','TICKETPULSE_M403C2_EVIDENCE_DIR','TICKETPULSE_M403C3_EVIDENCE_DIR']:
  env[key]=str(output/key.lower());Path(env[key]).mkdir()
 binary=runtime.RUNTIME/'bin'/tag;binary.mkdir(parents=True)
 results=[]
 def run(name,cmd,timeout=600,cwd=ROOT):
  started=datetime.datetime.now(datetime.timezone.utc).isoformat()
  with (output/(name+'.log')).open('x') as log:
   proc=subprocess.Popen(cmd,cwd=cwd,env=env,stdout=log,stderr=subprocess.STDOUT)
   import time
   deadline=time.monotonic()+timeout
   while proc.poll() is None:
    try:runtime.native.budget()
    except RuntimeError:proc.terminate();raise
    if time.monotonic()>deadline:proc.terminate();raise RuntimeError('Fixed suite timeout')
    time.sleep(1)
  result={'name':name,'command':cmd,'started':started,'completed':datetime.datetime.now(datetime.timezone.utc).isoformat(),'exit_code':proc.returncode,'log':str((output/(name+'.log')).relative_to(ROOT))}
  results.append(result);(output/'summary.json').write_text(json.dumps({'results':results,'state':'PASS' if all(x['exit_code']==0 for x in results) else 'FAIL'},indent=2))
  print(json.dumps(result),flush=True)
  if proc.returncode:raise SystemExit(proc.returncode)
 if a.mode in ['build','m6','experiment','switch','regression']:
  for name in ['ticketpulse','ticketpulse-sync','ticketpulse-rebuild','ticketpulse-control','ticketpulse-auto']:
   path=binary/name;run('build-'+name,['go','build','-o',str(path),'./cmd/'+name])
   for key in list(env):
    if key.endswith('_BINARY') and Path(env[key]).name==name:env[key]=str(path)
   if name=='ticketpulse-auto':env['TICKETPULSE_AUTO_BINARY']=str(path)
 if a.mode=='m6':
  run('governance',['go','test','-race','-count=1','-v','./internal/causal','./internal/automation'])
  run('m6',['go','test','-race','-count=1','-v','-timeout=3m','-tags=integration,m2,m6','./internal/mysqlstore','-run=^TestM60'])
  run('flow',['go','test','-race','-count=1','-v','-tags=integration,m6','./internal/flowlimit'])
 if a.mode=='regression':
  run('mysql-regression',['go','test','-race','-count=1','-v','-timeout=10m','-tags=integration,m2,m3,m4','./internal/mysqlstore'])
  run('sync-regression',['go','test','-race','-count=1','-v','-timeout=3m','-tags=integration,m2,m3,m4','./internal/syncpipe'])
 if a.mode=='experiment':
  run('fullchain',['go','test','-race','-count=1','-v','-timeout=3m','-tags=integration,m2,m3,m6','./internal/mysqlstore','-run=^TestM6FinalBoundedFullChain$'])
 if a.mode=='switch':
  baseline=binary/'baseline-source';baseline.mkdir()
  archive=output/'baseline-source.tar'
  with archive.open('xb') as f:subprocess.run(['git','archive','--format=tar','b881aaf04b5d3964a6054ed6dac2e00055718e60'],cwd=ROOT,stdout=f,check=True)
  with tarfile.open(archive) as f:
   if any(Path(x.name).is_absolute() or '..' in Path(x.name).parts or x.issym() or x.islnk() for x in f.getmembers()):raise RuntimeError('Unsafe public baseline archive')
   f.extractall(baseline)
  legacy=binary/'ticketpulse-legacy-api';run('build-legacy',['go','build','-o',str(legacy),'./cmd/ticketpulse'],cwd=baseline);env['TICKETPULSE_LEGACY_API_BINARY']=str(legacy)
  test=binary/'ticketpulse-m6-switch.test'
  run('build-switch-test',['go','test','-race','-c','-tags=integration,m2,m3,m4,m403b,m403c1,m403c2,m403c3,m6','-o',str(test),'./internal/mysqlstore'])
  run('roundtrip',[str(test),'-test.count=1','-test.v','-test.timeout=5m','-test.run=^(TestM403C3RealForwardRollbackRevisionCursorAndBothTargets|TestM6FinalAutomationAcrossReadRoundtrip)$'],cwd=ROOT/'internal/mysqlstore')
 if a.mode=='static':
  run('unit-race',['go','test','-race','-count=1','./cmd/...','./internal/...','./db','./web','./scripts/demo_launcher'])
  run('vet',['go','vet','./cmd/...','./internal/...','./db','./web','./scripts/demo_launcher'])
  run('module-verify',['go','mod','verify'])
  run('python',['python3','-B','-m','unittest','discover','-s','scripts','-p','*_test.py'])
 (output/'source.json').write_text(json.dumps({'head':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'files':{str(f.relative_to(ROOT)):hashlib.sha256(f.read_bytes()).hexdigest() for d in ['cmd','internal','db','web'] for f in (ROOT/d).rglob('*') if f.is_file() and 'artifacts' not in f.parts}},indent=2))
 print('PASS '+str(output.relative_to(ROOT)))
if __name__=='__main__':main()

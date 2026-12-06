#!/usr/bin/env python3
"""Bounded current correctness checks on owned components plus a second MySQL."""
import argparse, contextlib, datetime, io, json, subprocess, hashlib
import m6_environment as components
import m6_redis as quota
from runtime import mysql_process as mysql

ROOT=components.ROOT
OUT=ROOT/'.local/verification'
SECOND=ROOT/'.local/final-polish/mysql-b'
PORT=33319

def second():
    mysql.R,mysql.STATE,mysql.ADMIN=SECOND,SECOND/'instance.json',SECOND/'admin.cnf'
    mysql.PORT,mysql.OUT=PORT,OUT/'runtime/mysql-b'
    return mysql

def env():
    for folder in [OUT/"checks",OUT/"runtime"]:folder.mkdir(parents=True,exist_ok=True,mode=0o700)
    values=components.environment();redis_owner=quota.owned();values["TICKETPULSE_REDIS_ADDR"]="127.0.0.1:"+str(redis_owner["port"]);m=second()
    if not m.STATE.exists() or not m.owned(m.state().get('pid')):
        with contextlib.redirect_stdout(io.StringIO()):m.start('baseline')
    marker=m.state()
    actual=m.sql('SELECT @@server_uuid,@@port,@@datadir;').strip().split()
    if actual!=[marker['server_uuid'],str(PORT),str(SECOND/'data')+'/']:raise RuntimeError('Second MySQL ownership differs')
    # Same credentials/security as the actual replication connector. Secrets
    # remain in this process and its child environment, never output files.
    user,password=values['TICKETPULSE_CDC_USER'],values['TICKETPULSE_CDC_PASSWORD']
    if not user.replace('_','').isalnum() or not password.isalnum():raise RuntimeError('Unexpected private fixture credential format')
    try:m.sql("CREATE USER IF NOT EXISTS '"+user+"'@'127.0.0.1' IDENTIFIED BY '"+password+"';GRANT REPLICATION SLAVE,REPLICATION CLIENT ON *.* TO '"+user+"'@'127.0.0.1';")
    except RuntimeError:raise RuntimeError('Second MySQL replication account setup failed') from None
    values.update(TICKETPULSE_POLISH_SOURCE_B_ADDR='127.0.0.1:'+str(PORT),TICKETPULSE_POLISH_SOURCE_B_UUID=marker['server_uuid'])
    values['TICKETPULSE_M6_EVIDENCE_DIR']=str(OUT/'runtime/regression')
    values['TICKETPULSE_M403A_EVIDENCE_DIR']=str(OUT/'runtime/managed')
    tag=datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
    values['TICKETPULSE_M6_EVIDENCE_DIR']=str(OUT/'runtime/check-runs'/tag/'evidence')
    values['TICKETPULSE_M403A_EVIDENCE_DIR']=str(OUT/'runtime/check-runs'/tag/'managed')
    binary=ROOT/'.local/final-polish/bin'/tag;binary.mkdir(parents=True)
    for key,name in [('API','ticketpulse'),('SYNC','ticketpulse-sync'),('AUTO','ticketpulse-auto'),('CONTROL','ticketpulse-control'),('REBUILD','ticketpulse-rebuild')]:
        with (OUT/'checks'/('build-'+tag+'-'+name+'.log')).open('w') as stream:
            subprocess.run(['go','build','-o',str(binary/name),'./cmd/'+name],cwd=ROOT,stdout=stream,stderr=subprocess.STDOUT,check=True)
        values['TICKETPULSE_'+key+'_BINARY']=str(binary/name)
    source_files=[]
    for base in ['cmd','internal','db','web','configs','scripts','tests']:
        for path in (ROOT/base).rglob('*'):
            if path.is_file() and path.suffix in ['.go','.sql','.lua','.js','.css','.py','.json'] and 'artifacts' not in path.parts and '__pycache__' not in path.parts:
                source_files.append({'path':str(path.relative_to(ROOT)),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
    (OUT/'checks'/('inputs-'+tag+'.json')).write_text(json.dumps({'head':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'uncommitted':True,'source':source_files,'binaries':[{ 'path':str(p.relative_to(ROOT)), 'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in binary.iterdir()]},indent=2))
    (OUT/'runtime/source-ownership.json').write_text(json.dumps({'A':{'port':33318,'uuid':values['TICKETPULSE_TEST_SERVER_UUID']},'B':{'port':PORT,'uuid':marker['server_uuid'],'pid':marker['pid'],'datadir':marker['datadir']},'same_credentials_for_probe_and_replication':True,'tls':'both currently plain TCP'},indent=2))
    return values

def main():
    parser=argparse.ArgumentParser();parser.add_argument('mode',choices=['cdc','regression','business','redis','stop-b']);args=parser.parse_args()
    if args.mode=='stop-b':second().stop();return
    values=env()
    if args.mode=='business':
        tags='integration'
        files=['integration_test.go','actions_integration_test.go','lifecycle_integration_test.go','collaboration_integration_test.go','session_integration_test.go']
        names=[]
        for name in files:names.extend(__import__('re').findall(r'^func (Test\w+)\(', (ROOT/'internal/mysqlstore'/name).read_text(),__import__('re').M))
        if not names:raise RuntimeError('business test selection is empty')
        pattern='^('+ '|'.join(names)+')$'
    elif args.mode=='redis':
        tags='integration,m6';pattern='^TestM603Shared|^TestM603Config|^TestRedis'
    elif args.mode=='cdc':
        tags='integration,m2,m3,m4,m6';pattern='^TestFinalPolishCDC'
    else:
        tags='integration,m2,m3,m4,m6';pattern='^TestFinalPolish|^TestM6Product|^TestM601(UserAndAutoConcurrentVersionFence|ReceiptCollisionRollsBackStagedEffect|ConfigFreezeDisablePermissionAndStaleInput|AtomicRollbackUnknownCommitAndConcurrentReplay|KafkaCDCOffsetAndPostCommitRecovery)$|^TestM602Real|^TestM2Kafka|^TestM3|^TestM503|^TestM504|^TestM403A(LegacyGate|FreezeDrains)|^TestSlim|^TestM4' 
    command=['go','test','-race','-count=1','-v','-timeout=6m','-tags='+tags,('./internal/flowlimit' if args.mode=='redis' else './internal/mysqlstore'),'-run='+pattern]
    stamp=datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
    log=OUT/'checks'/(args.mode+'-'+stamp+'.log')
    with log.open('w') as stream:result=subprocess.run(command,cwd=ROOT,env=values,stdout=stream,stderr=subprocess.STDOUT)
    (OUT/'checks'/(args.mode+'.json')).write_text(json.dumps({'command':command,'exit_code':result.returncode,'log':str(log.relative_to(ROOT)),'evidence_dir':values['TICKETPULSE_M6_EVIDENCE_DIR']},indent=2))
    print(json.dumps({'mode':args.mode,'exit_code':result.returncode,'log':str(log.relative_to(ROOT)),'evidence_dir':values['TICKETPULSE_M6_EVIDENCE_DIR']}))
    raise SystemExit(result.returncode)
if __name__=='__main__':main()

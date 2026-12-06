#!/usr/bin/env python3
"""Small reproducible M6 project on the already owned component environment."""
import argparse, datetime, hashlib, json, os, re, secrets, signal, subprocess, time, urllib.request
from pathlib import Path
import m6_environment as components
import m6_redis as quota
ROOT=components.ROOT

def stamp():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def private(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('x') as f:json.dump(value,f,ensure_ascii=False,indent=2)
    os.chmod(path,0o600)
def read(marker):
    marker=marker.resolve()
    if not marker.is_relative_to(components.RUNTIME/'project-runs') or marker.name!='marker.json':raise RuntimeError('Owned project marker required')
    data=json.loads(marker.read_text())
    if data['runtime']!=str(marker.parent) or not re.fullmatch(r'ticketpulse_test_m6_[0-9a-f]{16}',data['schema']):raise RuntimeError('Project marker identity differs')
    if data['api'] not in ['127.0.0.1:18103','127.0.0.1:18106']:raise RuntimeError('Owned API endpoint differs')
    components.PORTS['api']=int(data['api'].split(':')[1])
    return data,json.loads((marker.parent/'environment.json').read_text())
def env_with(values):
    e={k:v for k,v in os.environ.items() if not k.startswith('TICKETPULSE_')};e.update(values);return e
def run(data,values,name,args,tag):
    log=Path(data['output'])/(tag+'.log')
    with log.open('x') as f:r=subprocess.run([str(Path(data['binary'])/name)]+args,cwd=ROOT,env=env_with(values),stdout=f,stderr=subprocess.STDOUT,timeout=30)
    if r.returncode:raise RuntimeError('Project command failed; see '+str(log.relative_to(ROOT)))
    return log.read_text()
def new():
    values=components.environment();quota.owned()
    if components.native.occupied(components.PORTS['api']):raise RuntimeError('Project API endpoint occupied; no takeover')
    tag=datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
    folder=components.RUNTIME/'project-runs'/tag;folder.mkdir(parents=True)
    output=components.OUT/'project'/tag;output.mkdir(parents=True)
    binary=folder/'bin';binary.mkdir()
    schema='ticketpulse_test_m6_'+secrets.token_hex(8)
    if components.native.sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='"+schema+"';").strip()!='0':raise RuntimeError('Random schema exists')
    components.native.sql('CREATE DATABASE '+schema+' CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;')
    files=['db/schema.sql','db/seed.sql','db/login_seed.sql','db/migrations/006_search_sync.sql','db/migrations/007_analytics_sync.sql','db/migrations/008_kafka_sync.sql','tests/analytics/prd_ten_tickets.sql']
    components.native.sql('USE '+schema+';'+chr(10).join((ROOT/f).read_text() for f in files)+';ALTER TABLE ticket_create_requests AUTO_INCREMENT=100;')
    password=secrets.token_urlsafe(18)
    hashed=subprocess.run(['/usr/sbin/htpasswd','-niBC','12','test'],input=password+chr(10),text=True,capture_output=True,check=True).stdout.strip().split(':',1)[1]
    if not re.fullmatch(r'[$]2[aby][$]12[$][./A-Za-z0-9]{53}',hashed):raise RuntimeError('Private bcrypt hash invalid')
    components.native.sql("USE "+schema+";UPDATE login_accounts SET password_hash='"+hashed+"';")
    dsn='root@unix('+str(components.RUNTIME/'mysql/mysql.sock')+')/'+schema
    e={k:v for k,v in values.items() if k in ['TICKETPULSE_CDC_ADDR','TICKETPULSE_CDC_USER','TICKETPULSE_CDC_PASSWORD','TICKETPULSE_ES_URL','TICKETPULSE_CK_URL','TICKETPULSE_KAFKA_BROKERS']}
    e.update(TICKETPULSE_DSN=dsn,TICKETPULSE_SYNC_DSN=dsn,TICKETPULSE_AUTO_DSN=dsn,TICKETPULSE_CONTROL_DSN=dsn,TICKETPULSE_SEARCH_INDEX=schema+'_tickets_v1',TICKETPULSE_CK_DATABASE=schema+'_analytics_v1',TICKETPULSE_CURSOR_KEY=secrets.token_hex(32),TICKETPULSE_REQUIRE_WRITE_GATE='true',TICKETPULSE_REDIS_ADDR='127.0.0.1:'+str(quota.PORT))
    data=dict(runtime=str(folder),output=str(output),binary=str(binary),schema=schema,created=stamp(),api='127.0.0.1:'+str(components.PORTS['api']),namespace='m6_'+tag[:15].replace('T','_'),capture_server_id=100000+secrets.randbelow(2**31-100000),children=[])
    private(folder/'environment.json',e);private(folder/'login.json',dict(password=password,accounts=['alice','it-agent','device-agent','supervisor']))
    for name in ['ticketpulse','ticketpulse-sync','ticketpulse-control','ticketpulse-rebuild','ticketpulse-auto']:
        with (output/('build-'+name+'.log')).open('x') as f:subprocess.run(['go','build','-o',str(binary/name),'./cmd/'+name],cwd=ROOT,stdout=f,stderr=subprocess.STDOUT,check=True,timeout=60)
    data['binary_sha256']={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in binary.iterdir()}
    run(data,e,'ticketpulse-control',['-mode=migrate'],'migration-011')
    install=json.loads(run(data,e,'ticketpulse-auto',['-mode=migrate'],'migration-016'))
    if install['gate']['state']!='FROZEN':raise RuntimeError('M6 install unexpectedly reopened writes')
    # No pre-migration API writer exists in this new fixture. Explicitly resume
    # only the exact recorded freeze, then publish config for future user roots.
    run(data,e,'ticketpulse-control',['-mode=resume','-freeze-id='+install['gate']['freeze_id']],'resume-install')
    run(data,e,'ticketpulse-auto',['-mode=configure','-user=5','-config=configs/automation.example.json'],'configure')
    private(folder/'marker.json',data)
    print(json.dumps({'state':'PREPARED','marker':str((folder/'marker.json').relative_to(ROOT)),'schema':schema,'output':str(output.relative_to(ROOT))}))

def process_matches(data,child):
    path=str(Path(data['binary'])/child['name'])
    if hashlib.sha256(Path(path).read_bytes()).hexdigest()!=data['binary_sha256'][child['name']]:raise RuntimeError('Immutable project binary changed')
    try:cmd=subprocess.check_output(['ps','-p',str(child['pid']),'-o','command='],text=True).strip()
    except subprocess.CalledProcessError:return False
    if not (cmd==path or cmd.startswith(path+' ')):raise RuntimeError('PID ownership differs; no signal sent')
    return True

def start(marker):
    data,values=read(marker);components.environment();quota.owned()
    if any(process_matches(data,c) for c in data['children']):raise RuntimeError('Project child already running')
    if components.native.occupied(components.PORTS['api']):raise RuntimeError('Unowned API endpoint occupied')
    data['children']=[];generation=datetime.datetime.now(datetime.timezone.utc).strftime('%H%M%S.%f')
    commands=[('capture','ticketpulse-sync',['-mode=capture','-server-id='+str(data.get('capture_server_id',16006))]),('es','ticketpulse-sync',['-mode=consume']),('ck','ticketpulse-sync',['-mode=ck']),('api','ticketpulse',['-listen='+data['api'],'-routing=configs/local.json'])]
    for component,name,args in commands:
        with (Path(data['output'])/(generation+'-'+component+'.log')).open('x') as f:p=subprocess.Popen([str(Path(data['binary'])/name)]+args,cwd=ROOT,env=env_with(values),stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
        data['children'].append(dict(component=component,name=name,pid=p.pid,started=stamp()))
        marker.write_text(json.dumps(data,ensure_ascii=False,indent=2))
    deadline=time.monotonic()+12
    while time.monotonic()<deadline:
        try:
            status=json.loads(run(data,values,'ticketpulse-sync',['-mode=status'],'probe-'+secrets.token_hex(3)))
            if (status.get('cdc_checkpoint') or {}).get('bootstrap_complete'):break
        except (RuntimeError,KeyError,json.JSONDecodeError):pass
        time.sleep(.2)
    else:raise RuntimeError('CDC bootstrap fixed startup deadline')
    with (Path(data['output'])/(generation+'-auto.log')).open('x') as f:p=subprocess.Popen([str(Path(data['binary'])/'ticketpulse-auto'),'-quota-namespace='+data['namespace']],cwd=ROOT,env=env_with(values),stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
    data['children'].append(dict(component='auto',name='ticketpulse-auto',pid=p.pid,started=stamp()));marker.write_text(json.dumps(data,ensure_ascii=False,indent=2))
    deadline=time.monotonic()+12
    while time.monotonic()<deadline:
        if not all(process_matches(data,c) for c in data['children']):raise RuntimeError('Owned project child exited before readiness; inspect component logs')
        try:
            with urllib.request.urlopen('http://'+data['api']+'/readyz',timeout=1) as r:
                if r.status==200:break
        except (urllib.error.URLError,TimeoutError):pass
        time.sleep(.1)
    else:raise RuntimeError('API readiness fixed startup deadline')
    print(json.dumps({'state':'RUNNING','marker':str(marker.relative_to(ROOT)),'api':'http://'+data['api'],'children':data['children']}))

def stop(marker):
    data,_=read(marker)
    for child in reversed(data['children']):
        if process_matches(data,child):os.kill(child['pid'],signal.SIGTERM)
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        alive=[c for c in data['children'] if process_matches(data,c)]
        if not alive:break
        time.sleep(.1)
    else:raise RuntimeError('Owned project children did not exit; no broad kill')
    data['stopped']=stamp();marker.write_text(json.dumps(data,ensure_ascii=False,indent=2));print(json.dumps({'state':'STOPPED','all_children_exited':True,'marker':str(marker.relative_to(ROOT))}))

def status(marker):
    data,e=read(marker)
    alive={c['component']:process_matches(data,c) for c in data['children']}
    state=json.loads(run(data,e,'ticketpulse-auto',['-mode=status'],'status-'+secrets.token_hex(3)))
    print(json.dumps({'state':'RUNNING' if alive and all(alive.values()) else 'STOPPED_OR_PARTIAL','processes':alive,'automation':state}))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('mode',choices=['new','start','status','stop']);p.add_argument('--marker',type=Path);p.add_argument('--api-port',type=int,choices=[18103,18106],default=18103);a=p.parse_args();components.PORTS['api']=a.api_port
    if a.mode=='new':new();return
    if a.marker is None:raise RuntimeError('Explicit --marker required')
    marker=a.marker.resolve();read(marker)
    globals()[a.mode](marker)
if __name__=='__main__':main()

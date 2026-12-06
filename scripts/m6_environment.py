#!/usr/bin/env python3
"""Own fresh M6 native resources; retained environments are never selected."""
import argparse, contextlib, io, json, os, secrets, shutil, subprocess, urllib.request
from pathlib import Path
from runtime import native as native
ROOT=Path(__file__).resolve().parents[1]
RUNTIME=ROOT/'.local/m6-final'
OUT=ROOT/'.local/m6-final/evidence'
PORTS=dict(mysql=33318,kafka=19114,controller=19115,es=19212,es_transport=19314,ck=18135,ck_native=19013,api=18103)
def configure():
    native.RUNTIME,native.OUT=RUNTIME,OUT
    native.MYSQL,native.ES=RUNTIME/'mysql',RUNTIME/'elasticsearch'
    native.CK,native.KAFKA=RUNTIME/'clickhouse',RUNTIME/'kafka'
    native.MYSQL_PORT,native.KAFKA_PORT,native.CONTROLLER_PORT=PORTS['mysql'],PORTS['kafka'],PORTS['controller']
    native.ES_PORT,native.ES_TRANSPORT=PORTS['es'],PORTS['es_transport']
    native.CK_PORT,native.CK_NATIVE,native.APP_PORT=PORTS['ck'],PORTS['ck_native'],PORTS['api']
    native.ES_URL,native.CK_URL='http://127.0.0.1:'+str(PORTS['es']),'http://127.0.0.1:'+str(PORTS['ck'])
    native.ENV=RUNTIME/'environment.json'
    def safe():
        if RUNTIME.resolve()!=ROOT/'.local/m6-final' or OUT.resolve()!=ROOT/'.local/m6-final/evidence' or len(set(PORTS.values()))!=len(PORTS):raise RuntimeError('M6 resource boundary differs')
    native.safe_paths=safe
    def budget():
        used=0
        for directory,_,files in os.walk(RUNTIME,followlinks=False):
            for name in files:
                try:
                    p=Path(directory)/name
                    if not p.is_symlink():used+=p.stat().st_size
                except FileNotFoundError:pass
        free=shutil.disk_usage(ROOT).free
        rss=sum(int(line.split(None,1)[0])*1024 for line in subprocess.check_output(['ps','-axo','rss,command'],text=True).splitlines() if str(RUNTIME) in line and line.strip().split(None,1)[0].isdigit())
        v={'test_disk_bytes':used,'free_disk_bytes':free,'owned_rss_bytes':rss,'limits':{'test_disk_bytes':4*1024**3,'min_free_disk_bytes':10*1024**3,'owned_rss_bytes':5*1024**3}}
        if used>4*1024**3 or free<10*1024**3 or rss>5*1024**3:raise RuntimeError('M6 finite experiment budget exceeded: '+json.dumps(v))
        return v
    native.budget=budget
    safe()
def start():
    configure()
    if native.ENV.exists():raise RuntimeError('M6 environment exists; use verify, never overwrite')
    for name,port in PORTS.items():
        if native.occupied(port):raise RuntimeError('Unowned port occupied: '+name)
    RUNTIME.mkdir(parents=True,exist_ok=True);OUT.mkdir(parents=True,exist_ok=True)
    native.budget()
    with contextlib.redirect_stdout(io.StringIO()) as startup:native.mysql_runtime().start('baseline')
    (OUT/'mysql-start.json').write_text(startup.getvalue())
    native.es_start()
    # Private finite fixture: absolute disk watermarks match the >=10GiB stop gate.
    settings={'persistent':{'cluster.routing.allocation.disk.watermark.low':'10gb','cluster.routing.allocation.disk.watermark.high':'9gb','cluster.routing.allocation.disk.watermark.flood_stage':'8gb'}}
    request=urllib.request.Request(native.ES_URL+'/_cluster/settings',data=json.dumps(settings).encode(),method='PUT',headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(request,timeout=10) as response:
        if not json.load(response).get('acknowledged'):raise RuntimeError('Owned ES watermarks not acknowledged')
    (OUT/'es-disk-settings.json').write_text(json.dumps(settings,indent=2))
    native.ck_start();native.kafka_start()
    proof=native.verify()
    password=secrets.token_hex(24);user='m6_'+secrets.token_hex(5)
    native.sql("CREATE USER '"+user+"'@'127.0.0.1' IDENTIFIED BY '"+password+"';GRANT REPLICATION SLAVE,REPLICATION CLIENT ON *.* TO '"+user+"'@'127.0.0.1';")
    env={'TICKETPULSE_TEST_DSN':'root@unix('+str(native.MYSQL/'mysql.sock')+')/',
         'TICKETPULSE_TEST_SERVER_UUID':proof['mysql']['uuid'],'TICKETPULSE_CDC_ADDR':'127.0.0.1:'+str(PORTS['mysql']),
         'TICKETPULSE_CDC_USER':user,'TICKETPULSE_CDC_PASSWORD':password,'TICKETPULSE_ES_URL':native.ES_URL,
         'TICKETPULSE_CK_URL':native.CK_URL,'TICKETPULSE_KAFKA_BROKERS':'127.0.0.1:'+str(PORTS['kafka']),
         'TICKETPULSE_ISOLATED_SUITE':'m6-final','TICKETPULSE_M4_EVIDENCE_DIR':str(OUT/'regression/m4'),
         'TICKETPULSE_M503_EVIDENCE_DIR':str(OUT/'regression/m503'),'TICKETPULSE_M504_EVIDENCE_DIR':str(OUT/'regression/m504')}
    for name in ['rebuild','control','api','sync']:
        binary='ticketpulse' if name=='api' else 'ticketpulse-'+name
        env['TICKETPULSE_'+name.upper()+'_BINARY']=str(RUNTIME/'bin'/binary)
    native.private_file(native.ENV,json.dumps(env,indent=2))
    (OUT/'ownership.json').write_text(json.dumps(proof,indent=2)+chr(10))
    print(json.dumps({'state':'READY','ports':PORTS,'private_environment':str(native.ENV.relative_to(ROOT))}))
def environment():
    configure();native.verify()
    env={k:v for k,v in os.environ.items() if not k.startswith('TICKETPULSE_')}
    env.update(json.loads(native.ENV.read_text()));return env
def resume():
    configure()
    if not native.ENV.exists():raise RuntimeError('No M6 environment exists; use start for a fresh environment')
    saved=json.loads(native.ENV.read_text())
    for component in ['mysql','elasticsearch','clickhouse','kafka']:
        if not (RUNTIME/component/'instance.json').exists():raise RuntimeError('Owned component marker missing: '+component)
    for component in ['mysql','elasticsearch','clickhouse','kafka']:
        data=RUNTIME/component/'data'
        if data.is_symlink() or not data.is_dir() or not any(data.iterdir()):raise RuntimeError('Owned durable data missing; no reinitialization: '+component)
    if not (RUNTIME/'kafka/data/meta.properties').is_file():raise RuntimeError('Owned Kafka identity missing; no reinitialization')
    if not native.occupied(PORTS['mysql']):
        with contextlib.redirect_stdout(io.StringIO()):native.mysql_runtime().start('baseline')
    native.es_start();native.ck_start();native.kafka_start()
    proof=native.verify()
    if proof['mysql']['uuid']!=saved['TICKETPULSE_TEST_SERVER_UUID']:raise RuntimeError('Saved MySQL source differs')
    print(json.dumps({'state':'OWNED_RUNTIME_RESUMED','ports':PORTS,'data_preserved':True}))
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('mode',choices=['start','resume','verify','stop']);a=p.parse_args();configure()
    if a.mode=='start':start()
    elif a.mode=='resume':resume()
    elif a.mode=='verify':print(json.dumps(native.verify()))
    else:native.stop()

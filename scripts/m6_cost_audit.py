#!/usr/bin/env python3
"""Re-audit one existing bounded M6 run; no workload or resource mutation."""
import argparse, json, re, subprocess
from pathlib import Path
import m6_environment as runtime

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence',type=Path)
    args=parser.parse_args()
    path=args.evidence.resolve()
    if not path.is_relative_to(runtime.OUT.resolve()) or not path.name.endswith('-bounded-fullchain.json'):
        raise RuntimeError('Only an existing M6 fullchain evidence file is accepted')
    source=json.loads(path.read_text());data=source['data'];schema=source['schema']
    if not re.fullmatch(r'ticketpulse_test_[0-9a-f]{16}',schema):raise RuntimeError('Random schema identity differs')
    start=data['started'].replace('T',' ').removesuffix('Z');end=data['ended'].replace('T',' ').removesuffix('Z')
    for at in [start,end]:
        if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?',at):raise RuntimeError('Invalid measurement timestamp')
    runtime.configure();runtime.native.sql('SELECT 1;')
    sql="SELECT JSON_OBJECT('At',DATE_FORMAT(event_time,'%Y-%m-%dT%H:%i:%s.%fZ'),'Thread',thread_id,'Command',command_type,'SQLHex',HEX(argument)) FROM mysql.general_log WHERE event_time>='"+start+"' AND event_time<='"+end+"' AND command_type IN ('Query','Execute') AND thread_id IN (SELECT thread_id FROM mysql.general_log WHERE command_type='Connect' AND argument LIKE '% on "+schema+" using%') ORDER BY event_time LIMIT 20000;"
    cmd=[str(runtime.native.distribution_mysql.DIST/'bin/mysql'),'--defaults-file='+str(runtime.RUNTIME/'mysql/admin.cnf'),'--raw','--batch','--skip-column-names']
    raw=subprocess.run(cmd,input=sql,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=20,check=True).stdout
    rows=[json.loads(line) for line in raw.splitlines()]
    if len(rows)>=20000 or not rows:raise RuntimeError('SQL log absent or fixed observation bound exceeded')
    counts=dict(total_statements=len(rows),reads=0,writes=0,explicit_commits_including_read_snapshots=0,begin_statements=0)
    aggregate={}
    for row in rows:
        statement=bytes.fromhex(row.pop('SQLHex')).decode('utf8','replace').strip()
        upper=statement.upper()
        if upper.startswith('SELECT'):counts['reads']+=1
        elif upper.startswith(('INSERT','UPDATE','DELETE')):counts['writes']+=1
        elif upper=='COMMIT':counts['explicit_commits_including_read_snapshots']+=1
        elif upper.startswith('START TRANSACTION'):counts['begin_statements']+=1
        # Expanded bound values can contain binary hashes. Retain shape/count, not original values.
        statement=re.sub(r"'(?:''|\.|[^'])*'",'?',statement)
        statement=re.sub(r'[0-9]+([.][0-9]+)?','?',statement)
        row['SQL']=statement;aggregate[statement]=aggregate.get(statement,0)+1
    inserts=sum(v for k,v in aggregate.items() if k.startswith('INSERT INTO auto_event_receipts'))
    if inserts!=data['actual_effects']:raise RuntimeError('SQL receipt inserts differ from durable effect reconciliation')
    result=counts|dict(aggregate=aggregate,observer_reads_included=True,source='owned mysql.general_log Query/Execute, every connection to random schema',logging_overhead='enabled equally for all arms',audit_recovered_missing_idle_connections=True)
    target=path.with_name(path.name.replace('-bounded-fullchain.json','-complete-sql-audit.json'))
    if target.exists():
        existing=json.loads(target.read_text())
        if existing['result']['total_statements']!=counts['total_statements'] or existing['result']['aggregate']!=aggregate:raise RuntimeError('Existing audit differs; preserve both for investigation')
        print(json.dumps({'state':'VERIFIED','file':str(target.relative_to(runtime.ROOT)),**counts}));return
    with target.open('x') as output:json.dump(dict(schema=schema,started=data['started'],ended=data['ended'],result=result,samples=rows),output,indent=2)
    print(json.dumps({'state':'AUDITED','file':str(target.relative_to(runtime.ROOT)),**counts}))
if __name__=='__main__':main()


#!/usr/bin/env bash
# One line on the newest job: state, seconds, chunks read, event time reached, last checkpoint.
curl -s localhost:8081/jobs/overview | python3 -c "
import json,sys,urllib.request as u,datetime as d
g=lambda p:json.load(u.urlopen('http://localhost:8081/jobs/'+p))
j=max(json.load(sys.stdin)['jobs'],key=lambda x:x['start-time']); i=j['jid']; v=g(i)['vertices']
n=sum(x['metrics']['write-records'] for x in v if 'waveforms' in x['name'])
w=[]
for x in v:
    if 'association' in x['name']: w=[int(m['value']) for m in g(i+'/vertices/'+x['id']+'/watermarks')]
c=g(i+'/checkpoints'); h=c['history'][:1]
print(j['name'],j['state'],j['duration']//1000,'s chunks',n,'event time',[str(d.datetime.fromtimestamp(t/1000,d.timezone.utc))[:16] for t in w if 0<t<9e14],'checkpoints',{k:c['counts'][k] for k in('completed','failed')},[(x['state_size'],x['end_to_end_duration']) for x in h])"

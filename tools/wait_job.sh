#!/usr/bin/env bash
# tools/wait_job.sh RUN_ID [seconds]: waits until the job finishes or fails; prints state, duration and any error.
for i in $(seq $(( ${2:-90} / 2 ))); do
  s=$(curl -s localhost:8081/jobs/overview | python3 -c "
import json,sys
j=[x for x in json.load(sys.stdin)['jobs'] if x['name']=='pulse-$1']
print(*(max(j,key=lambda x:x['start-time'])[k] for k in ('state','duration','jid')) if j else ('NONE',0,''))")
  case $s in FINISHED*|FAILED*|CANCELED*|RESTARTING*|FAILING*) break;; esac
  sleep 2
done
echo "$1 $s"
case $s in FINISHED*) ;; *) curl -s localhost:8081/jobs/${s##* }/exceptions | python3 -c "import json,sys;[print(e['stacktrace'][:1800]) for e in json.load(sys.stdin)['exceptionHistory']['entries'][:1]]"; exit 1;; esac

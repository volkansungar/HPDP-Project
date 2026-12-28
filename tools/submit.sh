#!/usr/bin/env bash
# tools/submit.sh --mode live|bounded --run-id X [job arguments]; FLINK_OPTS holds flink run options (-p, -s ...)
for i in $(seq 60); do   # wait for a worker with free slots
  curl -sf localhost:8081/overview | grep -qE '"slots-available":[1-9]' && break; sleep 1
done
exec docker exec seismic-jobmanager-1 flink run -d ${FLINK_OPTS:-} -c edu.hpdp.pulse.PulseJob /jobs/pulse.jar "$@"

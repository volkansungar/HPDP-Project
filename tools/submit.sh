#!/usr/bin/env bash
# tools/submit.sh --mode live|bounded --run-id X [job arguments]; FLINK_OPTS holds flink run options (-p, -s ...)
exec docker exec seismic-jobmanager-1 flink run -d ${FLINK_OPTS:-} -c edu.hpdp.pulse.PulseJob /jobs/pulse.jar "$@"

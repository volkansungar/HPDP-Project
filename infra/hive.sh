#!/usr/bin/env bash
# Runs the SQL on standard input in Hive and prints the result tables. usage: infra/hive.sh < file.hql
# One at a time: Tez runs inside the single HiveServer2 process here, and two queries at once fail with "Invalid input path".
exec 9> /tmp/seismic-hive.lock; flock 9
docker exec -i seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -n hive --silent=true --outputformat=table -f /dev/stdin 2>&1 \
  | grep -vE 'SLF4J|WARN|No such file|^$'

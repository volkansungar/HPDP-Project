#!/usr/bin/env bash
# Runs the SQL on standard input in Hive and prints the result tables. usage: infra/hive.sh < file.hql
docker exec -i seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -n hive --silent=true --outputformat=table -f /dev/stdin 2>&1 \
  | grep -vE 'SLF4J|WARN|No such file|^$'

#!/usr/bin/env bash
# Usage: infra/cluster.sh up -d | ps | logs <service> | stop   (any docker compose command)
R="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$R/app/target"
exec docker compose -p seismic -f "$R/course-assets-v1/docker/docker-compose.yml" -f "$R/infra/docker-compose.override.yml" "$@"

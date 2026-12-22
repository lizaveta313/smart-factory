#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
compose_args=()
args=("$@")
for index in "${!args[@]}"; do
  if [[ "${args[index]}" == "--" ]]; then
    compose_args=("${args[@]:0:index}")
    shift "$((index + 1))"
    break
  fi
done
if (( $# == 0 )); then
  echo "Usage: scripts/flinkctl.sh [COMPOSE OPTIONS --] COMMAND [ARGUMENTS]" >&2
  exit 2
fi
if [[ "$1" == fresh || "$1" == restore ]]; then
  docker compose ${compose_args[@]+"${compose_args[@]}"} --profile kafka run --build --rm --no-deps -T kafka-init
  if [[ " $* " != *" --technical-sinks "* && " $* " != *" --trace-results "* ]]; then
    docker compose ${compose_args[@]+"${compose_args[@]}"} --profile persistence up -d --wait --wait-timeout 60 postgres
    docker compose ${compose_args[@]+"${compose_args[@]}"} --profile persistence run --build --rm --no-deps -T database-init
  fi
fi
exec docker compose ${compose_args[@]+"${compose_args[@]}"} exec -T jobmanager python -m processor.submit "$@"

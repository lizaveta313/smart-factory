#!/bin/bash
set -euo pipefail

case "${1:-}" in
  jobmanager|taskmanager)
    role=$1
    shift
    for value in "$FLINK_PARALLELISM" "$FLINK_TASK_SLOTS"; do
      [[ "$value" =~ ^[1-9][0-9]*$ ]] || { echo "Parallelism and slots must be positive integers" >&2; exit 1; }
    done
    for value in "$FLINK_JM_MEMORY" "$FLINK_TM_MEMORY"; do
      [[ "$value" =~ ^[1-9][0-9]*[mg]$ ]] || { echo "Flink process memory must use m or g" >&2; exit 1; }
    done
    config="$FLINK_HOME/conf/config.yaml"
    cp "$FLINK_HOME/conf/factory.yaml" "$config"
    python -m processor.config >> "$config"
    {
      printf 'parallelism.default: %s\n' "$FLINK_PARALLELISM"
      printf 'taskmanager.numberOfTaskSlots: %s\n' "$FLINK_TASK_SLOTS"
      printf 'jobmanager.memory.process.size: %s\n' "$FLINK_JM_MEMORY"
      printf 'taskmanager.memory.process.size: %s\n' "$FLINK_TM_MEMORY"
      if [[ "$role" == taskmanager ]]; then
        printf 'taskmanager.resource-id: %s\n' "$(hostname)"
      fi
    } >> "$config"
    exec "$FLINK_HOME/bin/$role.sh" start-foreground "$@"
    ;;
  *)
    exec "$@"
    ;;
esac

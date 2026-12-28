#!/usr/bin/env bash
set -euo pipefail

: "${REDIS_RESTORE_FILE:?Set REDIS_RESTORE_FILE to an RDB backup}"
: "${REDIS_RESTORE_DIR:?Set REDIS_RESTORE_DIR to an isolated restore directory}"
: "${REDIS_RESTORE_CONFIRM:=}"

if [[ "$REDIS_RESTORE_CONFIRM" != "YES" ]]; then
    printf '%s\n' 'Set REDIS_RESTORE_CONFIRM=YES to stage a restore' >&2
    exit 2
fi
if [[ ! -f "$REDIS_RESTORE_FILE" ]]; then
    printf '%s\n' 'Restore file does not exist' >&2
    exit 1
fi

umask 077
mkdir -p "$REDIS_RESTORE_DIR"
install -m 600 "$REDIS_RESTORE_FILE" "$REDIS_RESTORE_DIR/dump.rdb"
printf 'Staged RDB at %s/dump.rdb\n' "$REDIS_RESTORE_DIR"
printf '%s\n' 'Start an isolated Redis with that directory before restoring traffic'

#!/usr/bin/env bash
set -euo pipefail

: "${REDIS_BACKUP_DIR:?Set REDIS_BACKUP_DIR to a persistent backup directory}"
: "${REDIS_URL:=redis://127.0.0.1:6379/0}"

umask 077
mkdir -p "$REDIS_BACKUP_DIR"
timestamp=$(date -u +%Y%m%dT%H%M%SZ)
backup_file="$REDIS_BACKUP_DIR/redis-$timestamp.rdb"
redis-cli -u "$REDIS_URL" SAVE
redis-cli -u "$REDIS_URL" --rdb "$backup_file"
chmod 600 "$backup_file"
printf '%s\n' "$backup_file"

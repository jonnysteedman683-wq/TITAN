# Disaster recovery and staged rollout

## Redis durability

Use a managed Redis deployment with replication or Sentinel for production. The Compose Redis service is a development dependency, not a production HA design. Enable AOF, restrict network access, and store backups outside the Redis host.

Create an encrypted backup with:

```bash
export REDIS_BACKUP_DIR=/secure/backups/titan
export REDIS_URL='redis://:<password>@<redis-host>:6379/0'
scripts/backup_redis.sh
```

The script writes an RDB file with owner-only permissions. Keep backup credentials and files in your secret manager and backup system.

## Restore

Stage a restore only into an isolated Redis directory:

```bash
export REDIS_RESTORE_FILE=/secure/backups/titan/redis-<timestamp>.rdb
export REDIS_RESTORE_DIR=/isolated/titan-redis
export REDIS_RESTORE_CONFIRM=YES
scripts/restore_redis.sh
```

Start an isolated Redis with that directory, verify dataset counts and task streams, then cut over traffic. The restore script does not modify a live Redis database.

## Rollout stages

1. Deploy new workers and verify `/ready` and consumer lag in `/metrics`.
2. Deploy the supervisor and verify retry scheduling, DLQ depth, and escalation telemetry.
3. Deploy the gateway and verify `/health`, authenticated task submission, WebSocket telemetry, and metrics access.
4. Monitor consumer lag, retries, DLQ growth, traces, and error logs throughout each stage. Pause the rollout if lag or DLQ growth persists.

Rollback by restoring the previous worker, supervisor, and gateway images in reverse order. Replay DLQ entries only after the recovered consumers are healthy.

# Production deployment

Keep `docker-compose.yml` as the development baseline. Apply the production override for replicas, resource limits, and JSON log rotation:

```bash
docker compose -f docker-compose.yml -f deploy/docker-compose.production.yml config
```

For Swarm, deploy the combined files with your stack name. For Compose scaling, use the corresponding `--scale` flags for gateway, supervisor, and worker services.

The override does not make a single Redis instance highly available. Configure a managed HA Redis endpoint and update `REDIS_URL` for production services. Complete `docs/production-readiness.md` and `docs/disaster-recovery.md` before rollout.

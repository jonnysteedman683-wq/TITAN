# Production readiness checklist

## Security

- Use a dedicated sandbox runner for untrusted code; subprocess mode is for local smoke tests only.
- Configure scoped gateway tokens and keep master tokens in a secret manager.
- Separate Redis credentials and ACLs for gateway, supervisor, and workers.
- Do not mount the Docker socket into untrusted workers.
- Review tool approvals, task allowlists, network policies, and secret access before rollout.

## Deployment

- Validate the production Compose override with `docker compose -f docker-compose.yml -f deploy/docker-compose.production.yml config`.
- Use replicas and resource limits appropriate for the workload.
- Configure Redis HA, backups, and restore testing before accepting production tasks.
- Complete the staged rollout in `docs/disaster-recovery.md`.

## Operational verification

- Check `/health` and `/ready`.
- Inspect `/metrics` for consumer lag, retry counts, and DLQ depth.
- Verify structured logs and correlation-aware traces.
- Confirm `titan:audit` contains replay events and DLQ replay remains idempotent.

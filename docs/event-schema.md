# Event schema compatibility

## Current version

Event envelopes use schema version `1.0`. Required Redis fields are `event_id`, `correlation_id`, `event_type`, `sender`, `timestamp`, `schema_version`, and `payload`. The payload must be a JSON object.

## Migration policy

- Missing schema versions and version `0.9` are migrated to `1.0` when read.
- Unsupported versions raise `SchemaVersionError` and are preserved in the DLQ by stream consumers.
- New fields must be additive and optional for consumers using version `1.0`.
- Breaking payload or event-type changes require a new schema version and a migration runbook.
- Producers must write the current schema version; consumers must not silently accept unknown versions.

Run `pytest tests/test_envelopes.py` after changing envelope fields or migration rules.

# Ingestion

Owner: Eman.

Planned scope:
- reusable source ingestion patterns;
- POS daily file ingestion;
- FX and weather API ingestion;
- landing/Bronze handoff;
- retries, idempotency, scheduling metadata, and operational logging.

Keep source-specific parsing separate from shared ingestion mechanics. Do not hardcode secrets or environment-specific endpoints.

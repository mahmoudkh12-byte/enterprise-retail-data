# Current Azure Environment

This page records the environment details confirmed during setup. Re-check live Azure state before making changes; resource status can change.

## Confirmed resources

| Resource | Name | Confirmed configuration |
|---|---|---|
| Subscription | Azure for Students | Enabled |
| Resource group | rg-retail20 | Spain Central |
| ADLS Gen2 storage | adlsretail20 | StorageV2, Standard, HNS enabled, Hot, Standard_LRS, Spain Central |
| Synapse workspace | syn-retail20 | France Central, system-assigned managed identity |
| Spark pool | sparkpool | Spark 3.5, Small nodes, autoscale configured, auto-pause 15 minutes |

## Storage layout observed

- Containers: raw, curated, delta.
- Raw source directories: erp, fx, online, pos, weather.
- Delta directories: **verified present by Azure CLI** in the `delta` filesystem: `bronze/`, `silver/`, and `gold/` (all returned `isDirectory = true`). This confirms directory existence only; it does not confirm that Delta tables or data files have been written into them.
- Curated is intentionally reserved for published/exported outputs when needed.

Do not remove Synapse-managed folders under Raw. Do not duplicate Delta tables into Curated without an explicit publishing requirement.

## Identity and access

The Synapse workspace managed identity was granted Storage Blob Data Contributor at the storage-account scope. Verify the current role assignment in Azure before changing permissions; avoid adding duplicate or broader roles without a specific need.

## Cost controls

- Project budget target: USD 100.
- Stop Spark sessions when idle; an auto-pause setting does not replace checking active sessions/jobs.
- Dedicated SQL Pool has not been provisioned according to the last confirmed setup.
- Do not create or start paid compute without checking current Azure pricing and obtaining project approval.

## Region note

The storage account and Synapse workspace were created in different regions (Spain Central and France Central). This may affect latency and data-transfer costs. Do not migrate resources without comparing operational impact, current pricing, and project constraints.

## Security

Never commit keys, SAS tokens, passwords, connection strings, or real personal/customer data. This file intentionally contains resource names and non-secret configuration only.

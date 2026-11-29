# Architecture Decision Log

Record each important design decision here. A decision is not final until its status is marked Accepted and its owner/reviewer is recorded.

## Decision template

- ID:
- Title:
- Status: Proposed / Accepted / Superseded
- Date:
- Owner:
- Context:
- Decision:
- Consequences:
- Validation evidence:

## Initial decisions to resolve

### ADR-001: Raw and Delta storage layout
- Status: Proposed
- Owner: Mahmoud
- Context: The Azure storage account currently has Raw, Curated, and Delta containers. Delta has Bronze, Silver, and Gold directories. Raw has source folders for ERP, FX, online, POS, and weather.
- Decision needed: Confirm canonical paths, source subfolder naming, and whether master data has a dedicated Raw subfolder.
- Constraint: Do not delete or repurpose existing Synapse-managed paths.

### ADR-002: SQL serving strategy
- Status: Proposed
- Owner: Mahmoud
- Context: The project budget is USD 100 and a Dedicated SQL Pool is not currently provisioned.
- Decision needed: Determine whether serverless SQL is sufficient initially and define the evidence required before enabling a Dedicated SQL Pool.
- Constraint: No paid SQL compute should be enabled without explicit cost review.

### ADR-003: ERP CDC semantics
- Status: Proposed
- Owner: Mahmoud
- Context: ERP changes include inserts, updates, and deletes.
- Decision needed: Define ordering key, duplicate/replay behavior, transaction boundaries, and delete representation.
- Constraint: Silver/Gold state must be deterministic when a batch is replayed.

### ADR-004: POS sales measures
- Status: Proposed
- Owner: Eman, reviewed by Habiba
- Context: POS records include quantity, unit price, and discount.
- Decision needed: Define whether unit price is pre-discount or post-discount and approve the revenue formula and rounding rules.

### ADR-005: FX rate convention
- Status: Proposed
- Owner: Eman, reviewed by Mahmoud
- Context: FX data will be ingested from an external API.
- Decision needed: Define base currency, quote direction, effective date, precision, and conversion formula.

### ADR-006: Online event contract
- Status: Proposed
- Owner: Habiba and Wedad
- Context: Habiba generates events and Wedad processes the stream.
- Decision needed: Define event types, required fields per event type, event identity, event time, late-arrival policy, and schema evolution.

### ADR-007: Quality failure handling
- Status: Proposed
- Owner: Wedad
- Context: Invalid records must be observable without silently contaminating curated data.
- Decision needed: Define quarantine schema, severity levels, thresholds, and whether each failure blocks downstream processing.

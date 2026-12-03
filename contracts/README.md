# New Project Data Contract

This directory is reserved for the new Enterprise Retail Data Platform contract.

The legacy contract in the separate retail-platform repository is intentionally unchanged and must not be edited as part of this repository setup.

The new contract will be designed from the current architecture and active team ownership. Before adding its YAML source of truth, agree on:
- source entities and table grain;
- primary and foreign keys;
- column types and nullability;
- file/event formats and landing paths;
- CDC operation, ordering, replay, and delete semantics;
- event-type-specific validation;
- currency and FX rate semantics;
- timestamps, time zones, and audit metadata;
- ownership and handoff responsibilities.

Until these decisions are reviewed, do not treat this README as a data schema.

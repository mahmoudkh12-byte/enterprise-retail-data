# Spark & Lakehouse Processing

Wedad owns shared Spark/Delta processing and streaming. Mahmoud owns platform/source-system integration and ERP/CDC design.

Planned scope:
- reusable Spark/Delta helpers;
- Bronze-to-Silver and Silver-to-Gold transformations;
- online-event Structured Streaming;
- event-time watermarks, windows, checkpoints, and restart behavior;
- data-quality gates and quarantine handling;
- Delta maintenance procedures.

Keep notebooks thin and move reusable logic into tested Python modules where practical.

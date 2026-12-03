# Airflow Orchestration

Owner: Eman.

DAGs coordinate source ingestion, lakehouse processing, dbt runs, and end-to-end dependencies.

Every DAG should define ownership, retries, timeouts, failure behavior, schedule, and operational logging. Keep credentials outside the repository.

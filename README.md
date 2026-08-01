# Insurance Customer ETL Pipeline

A production-shaped nightly ingestion workflow for broker policy submissions. Apache Airflow coordinates validation, transformations, duplicate protection, PostgreSQL loading, reporting, and source-file archiving.

## Pipeline

`Extract → Validate → Transform → Check duplicates → Load PostgreSQL → Generate report → Archive CSV`

Rejected records (bad email, age under 18, invalid premium, missing address) are retained in `etl_errors` and `data/processed/<run_id>/errors.jsonl`. Duplicate policy numbers—either inside the file or already in the database—are skipped and audited.

## Start locally

```bash
cp .env.example .env
docker compose up --build airflow-init
docker compose up -d
python scripts/generate_sample_data.py
```

Open [http://localhost:8080](http://localhost:8080) and sign in with `admin` / `admin`. Trigger `insurance_customer_etl` manually, or leave it scheduled for 01:00 daily.

For a real deployment, set Airflow's SMTP configuration and add recipients with the DAG's `email` and `email_on_failure` default arguments; task retries and failure status are already surfaced in the Airflow UI.

After the run, inspect:

- `customers`, `staging_customers`, `etl_runs`, `etl_errors`, and `audit_logs` in PostgreSQL.
- `reports/etl_report_<run_id>.json` for the run summary.
- `data/archive/` for the successfully processed source CSV.

## Input contract

Required columns: `policy_number`, `first_name`, `last_name`, `email`, `date_of_birth`, `address`, `policy_type`, `premium`, `coverage_amount`, `policy_start_date`.

The DAG processes the oldest CSV in `data/incoming/`, giving each incoming broker file a deterministic queue order.

## Design notes

- Airflow tasks call isolated Python functions, so each phase is observable and retryable.
- A database uniqueness constraint is the final protection against duplicate policies.
- Invalid data is quarantined rather than silently discarded, preserving an audit trail.
- Source inputs are only moved to the archive after the report and run metrics succeed.

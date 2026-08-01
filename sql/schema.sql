CREATE TABLE IF NOT EXISTS customers (
  customer_id BIGSERIAL PRIMARY KEY,
  policy_number VARCHAR(40) UNIQUE NOT NULL,
  first_name VARCHAR(100) NOT NULL,
  last_name VARCHAR(100) NOT NULL,
  email VARCHAR(255) NOT NULL,
  date_of_birth DATE NOT NULL,
  age INTEGER NOT NULL CHECK (age >= 18),
  address TEXT NOT NULL,
  policy_type VARCHAR(50) NOT NULL,
  premium NUMERIC(12,2) NOT NULL CHECK (premium > 0),
  coverage_amount NUMERIC(14,2) NOT NULL,
  policy_start_date DATE NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging_customers (
  run_id VARCHAR(150) NOT NULL,
  policy_number VARCHAR(40) NOT NULL,
  first_name VARCHAR(100), last_name VARCHAR(100), email VARCHAR(255),
  date_of_birth DATE, age INTEGER, address TEXT, policy_type VARCHAR(50),
  premium NUMERIC(12,2), coverage_amount NUMERIC(14,2), policy_start_date DATE,
  staged_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS etl_runs (
  run_id VARCHAR(150) PRIMARY KEY,
  source_file TEXT NOT NULL,
  status VARCHAR(30) NOT NULL,
  processed_count INTEGER NOT NULL DEFAULT 0,
  inserted_count INTEGER NOT NULL DEFAULT 0,
  rejected_count INTEGER NOT NULL DEFAULT 0,
  duplicate_count INTEGER NOT NULL DEFAULT 0,
  started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at TIMESTAMPTZ,
  duration_seconds NUMERIC(12,2),
  report_path TEXT
);

CREATE TABLE IF NOT EXISTS etl_errors (
  error_id BIGSERIAL PRIMARY KEY,
  run_id VARCHAR(150) NOT NULL,
  source_row INTEGER,
  policy_number VARCHAR(40),
  error_type VARCHAR(50) NOT NULL,
  error_message TEXT NOT NULL,
  raw_record JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit_logs (
  audit_id BIGSERIAL PRIMARY KEY,
  run_id VARCHAR(150) NOT NULL,
  event_type VARCHAR(80) NOT NULL,
  message TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

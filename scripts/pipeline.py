"""Pure-Python pipeline functions called individually by the Airflow DAG."""
import json
import os
import re
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

ROOT = Path("/opt/airflow") if Path("/opt/airflow").exists() else Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
REPORTS = ROOT / "reports"
DB_URL = os.getenv("INSURANCE_DATABASE_URL", "postgresql+psycopg2://airflow:airflow@localhost:5432/insurance")
REQUIRED = ["policy_number", "first_name", "last_name", "email", "date_of_birth", "address", "policy_type", "premium", "coverage_amount", "policy_start_date"]

def _work(run_id):
    path = DATA / "processed" / run_id
    path.mkdir(parents=True, exist_ok=True)
    return path

def _write_errors(errors, run_id):
    path = _work(run_id) / "errors.jsonl"
    with path.open("a") as f:
        for error in errors:
            f.write(json.dumps(error, default=str) + "\n")
    return str(path)

def _log(run_id, event, message):
    with create_engine(DB_URL).begin() as conn:
        conn.execute(text("INSERT INTO audit_logs (run_id,event_type,message) VALUES (:r,:e,:m)"), {"r": run_id, "e": event, "m": message})

def extract(run_id):
    files = sorted((DATA / "incoming").glob("*.csv"), key=lambda p: p.stat().st_mtime)
    if not files:
        raise FileNotFoundError("No CSV files found in data/incoming")
    source = files[0]
    destination = _work(run_id) / "raw.csv"
    shutil.copy2(source, destination)
    with create_engine(DB_URL).begin() as conn:
        conn.execute(text("INSERT INTO etl_runs (run_id,source_file,status) VALUES (:r,:s,'RUNNING') ON CONFLICT (run_id) DO NOTHING"), {"r":run_id,"s":source.name})
    _log(run_id, "EXTRACTED", f"Copied {source.name} to run workspace")
    return {"run_id": run_id, "source": str(source), "raw": str(destination)}

def validate(artifact):
    df = pd.read_csv(artifact["raw"], dtype=str).fillna("")
    missing_columns = set(REQUIRED) - set(df.columns)
    if missing_columns:
        raise ValueError(f"CSV missing required columns: {sorted(missing_columns)}")
    accepted, errors = [], []
    for row_num, row in df.iterrows():
        record = row.to_dict(); reasons = []
        if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", record["email"].strip()): reasons.append("missing or invalid email")
        if not record["address"].strip(): reasons.append("missing address")
        try:
            dob = pd.to_datetime(record["date_of_birth"], errors="raise").date()
            age = (date.today() - dob).days // 365
            if age < 18: reasons.append("customer is under 18")
        except Exception: reasons.append("invalid date_of_birth"); age = None
        try:
            if float(record["premium"]) <= 0: reasons.append("invalid premium")
        except Exception: reasons.append("invalid premium")
        if reasons:
            errors.append({"source_row": int(row_num)+2, "policy_number": record.get("policy_number"), "error_type":"VALIDATION", "error_message":"; ".join(reasons), "raw_record":record})
        else:
            record["age"] = age; accepted.append(record)
    valid = _work(artifact["run_id"]) / "validated.csv"
    pd.DataFrame(accepted, columns=[*df.columns, "age"]).to_csv(valid, index=False)
    artifact.update(validated=str(valid), total=len(df), rejected=len(errors), errors=errors)
    _write_errors(errors, artifact["run_id"]); _log(artifact["run_id"], "VALIDATED", f"Accepted {len(accepted)}; rejected {len(errors)}")
    return artifact

def transform(artifact):
    df = pd.read_csv(artifact["validated"], dtype=str).fillna("")
    if not df.empty:
        for col in ["first_name", "last_name", "address", "policy_type"]: df[col] = df[col].str.strip().str.title()
        df["email"] = df["email"].str.strip().str.lower()
        df["policy_number"] = df["policy_number"].str.strip().str.upper()
        for col in ["date_of_birth", "policy_start_date"]: df[col] = pd.to_datetime(df[col]).dt.date.astype(str)
        for col in ["premium", "coverage_amount"]: df[col] = pd.to_numeric(df[col]).round(2)
    path = _work(artifact["run_id"]) / "transformed.csv"; df.to_csv(path, index=False)
    artifact["transformed"] = str(path); _log(artifact["run_id"], "TRANSFORMED", f"Normalized {len(df)} records")
    return artifact

def deduplicate(artifact):
    df = pd.read_csv(artifact["transformed"], dtype=str).fillna("")
    errors = []
    dup_mask = df.duplicated("policy_number", keep="first") if not df.empty else pd.Series([], dtype=bool)
    for i, row in df[dup_mask].iterrows(): errors.append({"source_row":int(i)+2,"policy_number":row["policy_number"],"error_type":"DUPLICATE_FILE","error_message":"Duplicate policy number in submission","raw_record":row.to_dict()})
    df = df[~dup_mask]
    if not df.empty:
        with create_engine(DB_URL).connect() as conn:
            existing = {x[0] for x in conn.execute(text("SELECT policy_number FROM customers WHERE policy_number = ANY(:p)"), {"p": df.policy_number.tolist()})}
        database_dupes = df[df.policy_number.isin(existing)]
        for i, row in database_dupes.iterrows(): errors.append({"source_row":int(i)+2,"policy_number":row["policy_number"],"error_type":"DUPLICATE_DATABASE","error_message":"Policy already exists","raw_record":row.to_dict()})
        df = df[~df.policy_number.isin(existing)]
    path = _work(artifact["run_id"]) / "load_ready.csv"; df.to_csv(path, index=False)
    artifact.update(load_ready=str(path), duplicates=len(errors)); artifact["errors"].extend(errors); _write_errors(errors, artifact["run_id"])
    _log(artifact["run_id"], "DEDUPLICATED", f"Skipped {len(errors)} duplicate records")
    return artifact

def load(artifact):
    df = pd.read_csv(artifact["load_ready"], dtype=str).fillna("")
    engine = create_engine(DB_URL)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM staging_customers WHERE run_id=:r"), {"r":artifact["run_id"]})
        if not df.empty:
            stage = df.copy(); stage.insert(0, "run_id", artifact["run_id"])
            stage.to_sql("staging_customers", conn, if_exists="append", index=False, method="multi")
            columns = "policy_number,first_name,last_name,email,date_of_birth,age,address,policy_type,premium,coverage_amount,policy_start_date"
            conn.execute(text(f"INSERT INTO customers ({columns}) SELECT {columns} FROM staging_customers WHERE run_id=:r ON CONFLICT (policy_number) DO NOTHING"), {"r":artifact["run_id"]})
        for e in artifact["errors"]:
            conn.execute(text("INSERT INTO etl_errors (run_id,source_row,policy_number,error_type,error_message,raw_record) VALUES (:run_id,:source_row,:policy_number,:error_type,:error_message,CAST(:raw_record AS jsonb))"), {**e,"run_id":artifact["run_id"],"raw_record":json.dumps(e["raw_record"], default=str)})
    artifact["inserted"] = len(df); _log(artifact["run_id"], "LOADED", f"Inserted {len(df)} customers")
    return artifact

def report(artifact):
    REPORTS.mkdir(exist_ok=True)
    with create_engine(DB_URL).connect() as conn:
        elapsed = float(conn.execute(text("SELECT EXTRACT(EPOCH FROM (now() - started_at)) FROM etl_runs WHERE run_id=:r"), {"r": artifact["run_id"]}).scalar_one())
    report_path = REPORTS / f"etl_report_{artifact['run_id']}.json"
    summary = {"run_id":artifact["run_id"],"source_file":Path(artifact["source"]).name,"processed":artifact["total"],"inserted":artifact["inserted"],"rejected":artifact["rejected"],"duplicates":artifact["duplicates"],"duration_seconds":round(elapsed,2),"generated_at":datetime.now(timezone.utc).isoformat()}
    report_path.write_text(json.dumps(summary, indent=2))
    with create_engine(DB_URL).begin() as conn:
        conn.execute(text("UPDATE etl_runs SET status='SUCCESS', processed_count=:p, inserted_count=:i, rejected_count=:x, duplicate_count=:d, completed_at=now(), duration_seconds=:t, report_path=:rp WHERE run_id=:r"), {"r":artifact["run_id"],"p":summary["processed"],"i":summary["inserted"],"x":summary["rejected"],"d":summary["duplicates"],"t":summary["duration_seconds"],"rp":str(report_path)})
    artifact["report"] = str(report_path); return artifact

def archive(artifact):
    source = Path(artifact["source"]); target = DATA / "archive" / f"{artifact['run_id']}_{source.name}"
    shutil.move(str(source), target); _log(artifact["run_id"], "ARCHIVED", f"Moved source to {target.name}")
    return {"archived_to": str(target), "report": artifact["report"]}

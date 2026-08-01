from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.utils.trigger_rule import TriggerRule
from scripts import pipeline

@dag(
    dag_id="insurance_customer_etl",
    start_date=datetime(2025, 1, 1),
    schedule="0 1 * * *",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["insurance", "etl", "portfolio"],
    doc_md="""Nightly insurance policy submission pipeline. Invalid rows are quarantined and valid policies are loaded atomically.""",
)
def insurance_customer_etl():
    @task
    def run_id(**context):
        return context["dag_run"].run_id.replace(":", "_").replace("+", "_")

    @task
    def extract(rid): return pipeline.extract(rid)
    @task
    def validate(a): return pipeline.validate(a)
    @task
    def transform(a): return pipeline.transform(a)
    @task
    def check_duplicates(a): return pipeline.deduplicate(a)
    @task
    def load_postgres(a): return pipeline.load(a)
    @task
    def generate_report(a): return pipeline.report(a)
    @task
    def archive_csv(a): return pipeline.archive(a)

    archive_csv(generate_report(load_postgres(check_duplicates(transform(validate(extract(run_id())))))))

insurance_customer_etl()

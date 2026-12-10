"""Manual immutable batches: raw -> typed ODS -> SCD2, with quality gates."""
from datetime import timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import get_current_context
import pendulum

from src import pipeline


@dag(
    dag_id="de2_product_pipeline",
    description="Incremental product events: raw, dbt ODS, SCD2, quality checks",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "de2", "retries": 2, "retry_delay": timedelta(seconds=10),
                  "execution_timeout": timedelta(minutes=5)},
    params={"batch_id": Param("batch_001", type="string", pattern=r"^[a-zA-Z0-9_-]{1,80}$")},
    tags=["de2", "incremental", "dbt", "scd2"],
    doc_md="""
    ## Product pipeline
    Input: `sample_data/<batch_id>.json`, passed in DAG run configuration.
    `batch_001` -> `batch_002` -> `batch_002` (replay); `batch_bad` must fail.
    Business time: event_at (UTC). History intervals: [valid_from, valid_to).
    Exactly one current version per product, including deletion tombstones.
    """,
)
def product_pipeline():
    @task
    def init_storage():
        pipeline.init_storage()

    @task
    def ingest_raw():
        batch_id = get_current_context()["params"]["batch_id"]
        try:
            return pipeline.ingest_raw(batch_id)
        except pipeline.DataQualityError as exc:
            raise AirflowFailException(str(exc)) from exc

    @task
    def validate_raw(batch_id):
        try:
            return pipeline.validate_raw(batch_id)
        except pipeline.DataQualityError as exc:
            # Deterministic bad data will not improve after retrying.
            raise AirflowFailException(str(exc)) from exc

    @task
    def dbt_build(batch_id):
        return pipeline.build_ods(batch_id)

    @task
    def update_scd2(batch_id):
        return pipeline.update_history(batch_id)

    @task
    def validate_warehouse(batch_id):
        try:
            pipeline.check_warehouse()
        except pipeline.DataQualityError as exc:
            raise AirflowFailException(str(exc)) from exc
        return batch_id

    @task
    def mark_processed(batch_id):
        pipeline.mark_processed(batch_id)

    initialized = init_storage()
    raw = ingest_raw()
    initialized >> raw
    mark_processed(validate_warehouse(update_scd2(dbt_build(validate_raw(raw)))))


dag = product_pipeline()

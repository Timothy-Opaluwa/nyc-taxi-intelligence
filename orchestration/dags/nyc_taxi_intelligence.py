"""NYC Taxi Intelligence pipeline and controlled historical replay."""

import json
from datetime import date, timedelta

import pendulum

from airflow.sdk import DAG, Param, task
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ROOT = "/opt/project"
PIPELINE_PYTHON = "/opt/venvs/pipeline/bin/python"
DBT = "/opt/venvs/dbt/bin/dbt"
DBT_PROJECT = "/opt/project/dbt/nyc_taxi_analytics"


with DAG(
    dag_id="nyc_taxi_intelligence",
    description="NYC Taxi Intelligence controlled historical replay",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "data-engineering",
        "retries": 0,
    },
    params={
        "period": Param(
            "2024-12",
            type="string",
            enum=["2024-12"],
        ),
        "execute": Param(
            False,
            type="boolean",
            description="Authorize controlled historical replay",
        ),
    },
    tags=[
        "nyc-taxi",
        "data-engineering",
        "gcp",
        "spark",
        "bigquery",
        "dbt",
    ],
) as dag:

    start = EmptyOperator(task_id="start")

    @task
    def prepare_parameters(params=None):
        """Prepare the bounded historical replay."""

        variables = {
            "fact_start_date": "2024-12-12",
            "fact_end_date": "2024-12-19",
            "mart_start_date": "2024-12-12",
            "mart_end_date": "2024-12-19",
            "quality_start_date": "2024-12-12",
            "quality_end_date": "2024-12-19",
        }

        return {
            "period": params["period"],
            "execute": "true" if params["execute"] else "false",
            "dbt_vars": json.dumps(variables),
        }

    parameters = prepare_parameters()

    common_env = {
        "PERIOD": "{{ ti.xcom_pull(task_ids='prepare_parameters')['period'] }}",
        "EXECUTE": "{{ ti.xcom_pull(task_ids='prepare_parameters')['execute'] }}",
        "DBT_VARS": "{{ ti.xcom_pull(task_ids='prepare_parameters')['dbt_vars'] }}",
    }

    ingest_source_data = BashOperator(
        task_id="ingest_source_data",
        cwd=PROJECT_ROOT,
        bash_command=f"""
        set -e
        if [ "$EXECUTE" = "true" ]; then
            {PIPELINE_PYTHON} -m ingestion.pipeline \
                --start "$PERIOD" --end "$PERIOD" --fail-fast
        else
            {PIPELINE_PYTHON} -m ingestion.pipeline \
                --start "$PERIOD" --end "$PERIOD" --fail-fast --dry-run
        fi
        """,
        env=common_env,
        append_env=True,
        execution_timeout=timedelta(minutes=30),
    )

    process_silver_data = BashOperator(
        task_id="process_silver_data",
        cwd=PROJECT_ROOT,
        bash_command=f"""
        set -e
        if [ "$EXECUTE" = "true" ]; then
            {PIPELINE_PYTHON} -m processing.silver_pipeline \
                --period "$PERIOD"
        else
            {PIPELINE_PYTHON} -m processing.silver_pipeline --help
        fi
        """,
        env=common_env,
        append_env=True,
        execution_timeout=timedelta(minutes=60),
    )

    load_warehouse_staging = BashOperator(
        task_id="load_warehouse_staging",
        cwd=PROJECT_ROOT,
        bash_command=(
            PIPELINE_PYTHON
            + ' -m warehouse.load_staging --period "$PERIOD"'
        ),
        env=common_env,
        append_env=True,
        execution_timeout=timedelta(minutes=15),
    )

    publish_warehouse_data = BashOperator(
        task_id="publish_warehouse_data",
        cwd=PROJECT_ROOT,
        bash_command=(
            PIPELINE_PYTHON
            + ' -m warehouse.publish_silver --period "$PERIOD"'
        ),
        env=common_env,
        append_env=True,
        execution_timeout=timedelta(minutes=15),
    )

    transform_analytics = BashOperator(
        task_id="transform_analytics",
        cwd=DBT_PROJECT,
        bash_command=f"""
        set -e

        if [ "$EXECUTE" = "true" ]; then

            {DBT} run --target portfolio \
                --vars "$DBT_VARS" \
                --select fct_taxi_trips

            {DBT} run --target portfolio \
                --vars "$DBT_VARS" \
                --select mart_daily_revenue \
                         mart_location_performance \
                         mart_trip_performance

            {DBT} run --target portfolio \
                --vars "$DBT_VARS" \
                --select mart_monthly_revenue \
                         mart_data_quality \
                         mart_pipeline_health

        else

            {DBT} compile --target portfolio \
                --vars "$DBT_VARS" \
                --select fct_taxi_trips

        fi
        """,
        env=common_env,
        append_env=True,
        execution_timeout=timedelta(minutes=30),
    )

    validate_analytics = BashOperator(
        task_id="validate_analytics",
        cwd=DBT_PROJECT,
        bash_command=f"""
        set -e

        if [ "$EXECUTE" = "true" ]; then

            {DBT} test --target portfolio \
                --vars "$DBT_VARS" \
                --select assert_stg_yellow_trips_quality \
                         dim_date \
                         dim_locations \
                         dim_payment \
                         mart_daily_revenue \
                         mart_monthly_revenue \
                         mart_location_performance \
                         mart_trip_performance \
                         mart_data_quality \
                         mart_pipeline_health

        else

            {DBT} ls --target portfolio \
                --vars "$DBT_VARS" \
                --resource-type test

        fi
        """,
        env=common_env,
        append_env=True,
        execution_timeout=timedelta(minutes=30),
    )

    finish = EmptyOperator(task_id="finish")

    (
        start
        >> parameters
        >> ingest_source_data
        >> process_silver_data
        >> load_warehouse_staging
        >> publish_warehouse_data
        >> transform_analytics
        >> validate_analytics
        >> finish
    )

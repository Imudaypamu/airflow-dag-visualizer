"""Nightly sales lakehouse pipeline: S3 landing -> Glue -> EMR Spark -> Redshift."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.emr import EmrAddStepsOperator
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.providers.amazon.aws.transfers.s3_to_redshift import S3ToRedshiftOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.utils.task_group import TaskGroup

ENV = Variable.get("env")

default_args = {"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="sales_lakehouse_nightly",
    schedule_interval="30 2 * * *",
    start_date=datetime(2024, 1, 1),
    default_args=default_args,
    tags=["sales", "lakehouse"],
) as dag:
    start = EmptyOperator(task_id="start")

    wait_orders = S3KeySensor(task_id="wait_for_orders", bucket_key="s3://acme-landing/orders/{{ ds }}/_SUCCESS")
    wait_customers = S3KeySensor(task_id="wait_for_customers", bucket_key="s3://acme-landing/customers/{{ ds }}/_SUCCESS", mode="reschedule", timeout=3600)

    with TaskGroup("raw_to_curated") as raw_to_curated:
        clean_orders = GlueJobOperator(task_id="clean_orders", job_name="clean-orders")
        clean_customers = GlueJobOperator(task_id="clean_customers", job_name="clean-customers")
        crawl = GlueCrawlerOperator(task_id="crawl_curated", config={"Name": "curated-crawler"})
        [clean_orders, clean_customers] >> crawl

    with TaskGroup("spark_aggregates") as spark_aggregates:
        add_step = EmrAddStepsOperator(task_id="submit_daily_agg", job_flow_id="{{ var.value.emr_cluster }}", steps=[])
        watch_step = EmrStepSensor(task_id="watch_daily_agg", job_flow_id="{{ var.value.emr_cluster }}", step_id="x")
        add_step >> watch_step

    load_redshift = S3ToRedshiftOperator(task_id="load_redshift", schema="mart", table="daily_sales", s3_bucket="acme-curated", s3_key="agg/")
    dq_check = SQLCheckOperator(task_id="dq_row_count", sql="SELECT COUNT(*) > 0 FROM mart.daily_sales")
    notify = BashOperator(task_id="notify", bash_command="echo done")
    archive = BashOperator(task_id="archive_landing", bash_command="aws s3 mv ...")

    start >> [wait_orders, wait_customers] >> raw_to_curated >> spark_aggregates
    spark_aggregates >> load_redshift >> dq_check
    dq_check.set_downstream(notify)

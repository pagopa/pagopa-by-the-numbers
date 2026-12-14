from __future__ import annotations

import json
from datetime import datetime, timedelta

from airflow import DAG
from cloudera.airflow.providers.operators.cde import CdeRunJobOperator

ENV = "${env.name}"
DP_NAME = "${dp.name}"
DOMAIN = "${dp.domain}"
PAUSED = json.loads("${env.dags.schedulePaused}")


def job(name: str) -> CdeRunJobOperator:
    return CdeRunJobOperator(task_id=name, job_name=f"{DP_NAME}-{name}-{ENV}")


with DAG(
    dag_id=f"{DP_NAME}-pipeline-{ENV}",
    schedule="0 5 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=PAUSED,
    default_args={"owner": "${dp.owner}", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["data-product", DP_NAME, DOMAIN],
) as dag:
    (
    job("gpd_data_extraction")>> job("gpd_top_10_enti_data_extraction")
    >> job("biz_event_data_extraction")
    >> job("fatturazione_data_extraction")
    >> job("psp_kpi_data_extraction")
    >> job("panoramica_data_extraction")>> job("panoramica_top_10_enti_data_extraction")
    )
   # >> job("export")

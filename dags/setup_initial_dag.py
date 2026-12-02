from datetime import datetime, timedelta
from pathlib import Path
import sys
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

APP_ROOT = Path('/app')
if str(APP_ROOT) not in sys.path:
    sys.path.insert(0, str(APP_ROOT))

from src.load.load_to_bq import load_crop
from src.notification.send_notification import (
    notify_airflow_success,
    notify_airflow_failure,
)

local_tz = pendulum.timezone('Asia/Jakarta')

default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'on_failure_callback': notify_airflow_failure,
}

with DAG(
    dag_id='setup_initial_irrigation_pipeline',
    description='One-time ingestion for static crop master data, dbt packages, seeds, and static dimensions',
    default_args=default_args,
    start_date=datetime(2026, 11, 1, tzinfo=local_tz),
    schedule=None,  # Manual trigger only (one-time setup)
    catchup=False,
    on_success_callback=notify_airflow_success,
    tags=['agriculture', 'setup', 'one-time', 'crop'],
) as dag:

    # load static crop.csv into bronze.stg_crop
    load_static_crop = PythonOperator(
        task_id='load_static_crop',
        python_callable=load_crop,
    )

    # 2. Install dbt packages & load static seed reference (ref_blaney_criddle_p)
    dbt_deps_and_seed = BashOperator(
        task_id='dbt_deps_and_seed',
        bash_command=(
            f'cd {APP_ROOT}/dbt_project && '
            f'dbt deps --profiles-dir . && '
            f'dbt seed --profiles-dir .'
        ),
    )

    # build static dimensions (dim_date, silver_crop, dim_crop)
    build_static_dimensions = BashOperator(
        task_id='build_static_dimensions',
        bash_command=(
            f'cd {APP_ROOT}/dbt_project && '
            f'dbt build --select dim_date silver_crop dim_crop --profiles-dir .'
        ),
    )

    [load_static_crop, dbt_deps_and_seed] >> build_static_dimensions
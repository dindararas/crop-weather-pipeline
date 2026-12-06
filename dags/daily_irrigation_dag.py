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

from src.load.load_to_bq import load_field, load_weather
from src.notification.send_notification import (
    send_irrigation_recommendations,
    notify_airflow_success,
    notify_airflow_failure,
)


default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
    'on_failure_callback': notify_airflow_failure,
}

with DAG(
    dag_id='daily_irrigation_pipeline',
    description='Daily incremental field/weather ingestion, dbt build, and Telegram farmer notification',
    default_args=default_args,
    start_date=pendulum.datetime(2026, 11, 1, tz='Asia/Jakarta'),
    schedule='0 6 * * *',  # Runs automatically every day at 06:00 WIB
    catchup=False,
    on_success_callback=notify_airflow_success,
    tags=['agriculture', 'daily', 'dbt', 'notification'],
) as dag:

    # extract latest field records from Google Sheets
    extract_gsheet = BashOperator(
        task_id='extract_gsheet',
        bash_command=f'python {APP_ROOT}/src/extract/extract_gsheet.py',
    )

    # load field data into bronze.stg_field (WRITE_TRUNCATE)
    load_daily_field = PythonOperator(
        task_id='load_daily_field',
        python_callable=load_field,
    )

    # build silver_field to extract coordinates for fetching weather data
    build_silver_field = BashOperator(
        task_id='build_silver_field',
        bash_command=f'cd {APP_ROOT}/dbt_project && dbt build --select silver_field --profiles-dir .',
    )

    # fetch daily weather
    extract_daily_weather = BashOperator(
        task_id='extract_daily_weather',
        bash_command=(
            f'python {APP_ROOT}/src/extract/extract_weather.py '
            f'--start-date {{{{ data_interval_end.in_timezone("Asia/Jakarta").subtract(days=2).strftime("%Y-%m-%d") }}}} '
            f'--end-date {{{{ data_interval_end.in_timezone("Asia/Jakarta").subtract(days=1).strftime("%Y-%m-%d") }}}}'
        ),
    )

    # load weather data into bronze.stg_weather_daily & stg_weather_hourly
    load_daily_weather = PythonOperator(
        task_id='load_daily_weather',
        python_callable=load_weather,
    )

    dbt_build_daily = BashOperator(
        task_id='dbt_build_daily',
        bash_command=(
            f'cd {APP_ROOT}/dbt_project && '
            f'dbt build --select +fact_daily_irrigation --exclude dim_date dim_crop silver_crop --profiles-dir .'
        ),
    )

    # send daily irrigation recommendations to the Farmer Telegram group and log to gold.notification_log
    send_notification = PythonOperator(
        task_id='send_irrigation_notification',
        python_callable=send_irrigation_recommendations,
    )

    # Pipeline task dependencies
    (
        extract_gsheet
        >> load_daily_field
        >> build_silver_field
        >> extract_daily_weather
        >> load_daily_weather
        >> dbt_build_daily
        >> send_notification
    )
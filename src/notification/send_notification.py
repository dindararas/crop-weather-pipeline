"""
send_notification.py is used to send daily irrigation recommendations to Farmer Telegram Bot,
log execution metrics into BigQuery gold.notification_log, and send pipeline alerts to Data Engineering Alert Bot
"""

# import libraries
import os
import logging
from datetime import datetime, timedelta
from pathlib import Path
import pytz
import requests
import pandas as pd
from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.api_core.retry import Retry
from google.cloud import bigquery
from google.oauth2 import service_account

# logging configuration
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s | %(levelname)s | %(message)s'
)
logger = logging.getLogger(__name__)

# set BASE directory and credentials path
BASE_DIR = Path(__file__).resolve().parents[2]
CREDENTIALS_PATH = BASE_DIR / 'gcp_key.json'

# load .env variables
env_path = BASE_DIR / '.env'
if env_path.exists():
    load_dotenv(env_path)

GCP_PROJECT_ID = os.getenv('GCP_PROJECT_ID')
TZ = 'Asia/Jakarta'

# Bot 1 : Farmer Irrigation Bot
FARMER_BOT_TOKEN = os.getenv('FARMER_TELEGRAM_BOT_TOKEN', '')
FARMER_CHAT_ID = os.getenv('FARMER_TELEGRAM_CHAT_ID', '')

# Bot 2 : Data Engineering Alert Bot
ALERT_BOT_TOKEN = os.getenv('ALERT_TELEGRAM_BOT_TOKEN', '')
ALERT_CHAT_ID = os.getenv('ALERT_TELEGRAM_CHAT_ID', '')

# configuration of retry mechanism for bigquery
bq_retry = Retry(
    initial=1, maximum=30, multiplier=2,
    deadline=180
)


def get_bq_client():
    """
    function to get Bigquery client using Service Account
    """
    if not CREDENTIALS_PATH.exists():
        logger.error(f'Service account key not found at: {CREDENTIALS_PATH}')
        raise FileNotFoundError(f'Service account key not found at: {CREDENTIALS_PATH}')

    credentials = service_account.Credentials.from_service_account_file(str(CREDENTIALS_PATH))
    return bigquery.Client(credentials=credentials, project=GCP_PROJECT_ID)


def send_telegram_message(bot_token, chat_id, text):
    """
    function to send markdown message via Telegram Bot API
    """
    if not bot_token or not chat_id:
        logger.warning('Bot token or chat_id is empty, skipping Telegram notification')
        return

    url = f'https://api.telegram.org/bot{bot_token}/sendMessage'
    payload = {
        'chat_id': str(chat_id),
        'text': text,
        'parse_mode': 'Markdown'
    }
    response = requests.post(url, json=payload, timeout=15)
    response.raise_for_status()


def already_sent_today(client, period_str):
    """
    function to check if notification for today has already been sent (idempotency check)
    period_str is the run date (today), not the date of the weather data
    """
    table_id = f'{GCP_PROJECT_ID}.gold.notification_log'
    try:
        client.get_table(table_id, retry=bq_retry)
        query = f"""
            SELECT COUNT(1) AS cnt
            FROM `{table_id}`
            WHERE period = DATE('{period_str}')
                AND status = 'SUCCESS'
                AND rows_sent > 0
        """
        result = list(client.query(query, retry=bq_retry).result(retry=bq_retry))
        return result[0]['cnt'] > 0
    except NotFound:
        return False


def get_today_notification_summary(client, period_str):
    """
    function to fetch latest notification row counts for today from gold.notification_log
    """
    table_id = f'{GCP_PROJECT_ID}.gold.notification_log'
    try:
        client.get_table(table_id, retry=bq_retry)
        query = f"""
            SELECT total_rows_fetched, rows_sent, status
            FROM `{table_id}`
            WHERE period = DATE('{period_str}')
            ORDER BY sent_at DESC
            LIMIT 1
        """
        rows = list(client.query(query, retry=bq_retry).result(retry=bq_retry))
        if rows:
            return dict(rows[0])
    except Exception as exc:
        logger.warning(f'Could not fetch notification summary: {exc}')
    return {'total_rows_fetched': 0, 'rows_sent': 0, 'status': 'UNKNOWN'}


def log_notification_to_bq(client, period_str, total_rows_fetched, rows_sent, status, error_message=''):
    """
    function to log row counts and delivery status into gold.notification_log
    """
    table_id = f'{GCP_PROJECT_ID}.gold.notification_log'
    log_df = pd.DataFrame([
        {
            'period': pd.to_datetime(period_str).date(),
            'sent_at': pd.Timestamp.now(tz=TZ),
            'total_rows_fetched': int(total_rows_fetched),
            'rows_sent': int(rows_sent),
            'status': status,
            'error_message': error_message[:500]
        }
    ])

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        autodetect=True
    )
    job = client.load_table_from_dataframe(log_df, table_id, job_config=job_config)
    job.result(retry=bq_retry)
    logger.info(f'Notification log saved to {table_id} ({rows_sent}/{total_rows_fetched} rows, status={status})')


def fetch_today_irrigation_data(client, period_str):
    """
    function to fetch irrigation recommendations from gold.fact_daily_irrigation
    period_str is the date of the weather data used for the recommendation (yesterday)
    """
    query = f"""
        SELECT
            period
            , field_id
            , crop_name
            , growth_stage
            , area_m2
            , avg_temperature
            , precipitation_mm
            , root_zone_moisture
            , net_irrigation_mm
            , recommended_irrigation_liters
            , estimated_irrigation_minutes
            , assumed_flow_liters_per_minute
        FROM `{GCP_PROJECT_ID}.gold.fact_daily_irrigation`
        WHERE period = DATE('{period_str}')
        ORDER BY field_id, crop_name
    """
    return [dict(row) for row in client.query(query, retry=bq_retry).result(retry=bq_retry)]


def format_irrigation_message(row):
    """
    function to format irrigation row into readable Indonesian Telegram message for farmers
    """
    date_str = str(row['period'])
    field_id = row['field_id']
    crop_name = row['crop_name']
    growth_stage = row['growth_stage']
    area_m2 = row.get('area_m2') or 0
    avg_temp = row.get('avg_temperature') or 0
    rainfall_mm = row.get('precipitation_mm') or 0
    soil_moisture_pct = round((row.get('root_zone_moisture') or 0) * 100, 1)

    need_mm = row.get('net_irrigation_mm') or 0.0
    liters = row.get('recommended_irrigation_liters') or 0.0
    minutes = row.get('estimated_irrigation_minutes') or 0.0
    flow_rate = row.get('assumed_flow_liters_per_minute') or 900.0

    # growth stage values follow silver_field: initial, mid, late
    stage_map = {
        'initial': 'Fase Awal',
        'mid': 'Fase Pertengahan',
        'late': 'Fase Akhir / Panen',
    }
    stage_label = stage_map.get(str(growth_stage).lower(), growth_stage)

    if need_mm <= 0:
        status_header = '✅ *TIDAK PERLU PENYIRAMAN HARI INI*'
        irrigation_details = (
            'Kelembapan tanah di zona akar masih mencukupi atau sudah terbantu curah hujan. '
            'Pompa irigasi tidak perlu dinyalakan hari ini.'
        )
    else:
        status_header = (
            '🚨 *PERINGATAN KEKERINGAN — SEGERA LAKUKAN PENYIRAMAN*'
            if need_mm >= 15.0
            else '💧 *JADWAL PENYIRAMAN HARIAN*'
        )
        hours = int(minutes // 60)
        rem_minutes = round(minutes % 60, 1)
        duration_str = (
            f'{hours} jam {rem_minutes} menit ({minutes} menit)'
            if hours > 0
            else f'{minutes} menit'
        )
        irrigation_details = (
            f'• *Kebutuhan Air:* {need_mm} mm ({liters:,.1f} Liter)\n'
            f'• *Estimasi Durasi Pompa/Katup:* *{duration_str}*\n'
            f'  _(Asumsi debit air {flow_rate:.0f} L/menit untuk luas lahan {area_m2:,.0f} m²)_'
        )

    return (
        f'🌾 *REKOMENDASI PENYIRAMAN HARIAN*\n'
        f'📅 Berdasarkan data: {date_str}\n'
        f'📍 Lahan: *{field_id}* | Tanaman: *{crop_name}* ({stage_label})\n\n'
        f'{status_header}\n'
        f'{irrigation_details}\n\n'
        f'📊 *Kondisi Cuaca & Tanah:*\n'
        f'• Suhu Rata-rata: {avg_temp}°C | Curah Hujan: {rainfall_mm} mm\n'
        f'• Kelembapan Tanah Zona Akar (0–27 cm): {soil_moisture_pct}%'
    )


def send_irrigation_recommendations(force=False):
    """
    main function to fetch yesterday irrigation data, send to Farmer Bot, and log to BigQuery
    """
    client = get_bq_client()
    now = datetime.now(pytz.timezone(TZ))
    # run date: used as the key in notification_log (idempotency check)
    today_str = now.strftime('%Y-%m-%d')
    # data date: recommendation is based on yesterday's complete weather data
    data_date_str = (now - timedelta(days=1)).strftime('%Y-%m-%d')

    if not force and already_sent_today(client, today_str):
        logger.info(f'Notifications for {today_str} were already sent (idempotent skip)')
        return {'total_rows_fetched': 0, 'rows_sent': 0, 'status': 'SKIPPED'}

    records = []
    rows_sent = 0
    try:
        records = fetch_today_irrigation_data(client, data_date_str)
        if not records:
            # fail loudly so the alert bot reports it, instead of a "succeeded" DAG with no data
            logger.warning(f'No rows found in fact_daily_irrigation for {data_date_str}')
            raise ValueError(f'No rows found in fact_daily_irrigation for {data_date_str}')

        for row in records:
            msg = format_irrigation_message(row)
            send_telegram_message(FARMER_BOT_TOKEN, FARMER_CHAT_ID, msg)
            rows_sent += 1

        log_notification_to_bq(client, today_str, len(records), rows_sent, 'SUCCESS')
        return {'total_rows_fetched': len(records), 'rows_sent': rows_sent, 'status': 'SUCCESS'}

    except Exception as exc:
        log_notification_to_bq(client, today_str, len(records), rows_sent, 'FAILED', str(exc))
        raise


# functions for airflow callbacks (Data Engineering Alert Bot)
def notify_airflow_success(context):
    dag_run = context.get('dag_run')
    dag_id = dag_run.dag_id if dag_run else 'unknown_dag'
    run_id = dag_run.run_id if dag_run else '-'
    exec_time = datetime.now(pytz.timezone(TZ)).strftime('%Y-%m-%d %H:%M:%S WIB')
    today_str = datetime.now(pytz.timezone(TZ)).strftime('%Y-%m-%d')

    client = get_bq_client()
    summary = get_today_notification_summary(client, today_str)
    fetched = summary.get('total_rows_fetched', 0)
    sent = summary.get('rows_sent', 0)
    notif_status = summary.get('status', 'UNKNOWN')

    msg = (
        f'✅ *AIRFLOW PIPELINE SUCCEEDED*\n'
        f'• *DAG:* `{dag_id}`\n'
        f'• *Run ID:* `{run_id}`\n'
        f'• *Completed At:* {exec_time}\n'
        f'• *Rows Processed:* {fetched} rows fetched from `fact_daily_irrigation`\n'
        f'• *Notifications Sent:* {sent}/{fetched} messages delivered (`{notif_status}`)'
    )
    send_telegram_message(ALERT_BOT_TOKEN, ALERT_CHAT_ID, msg)


def notify_airflow_failure(context):
    ti = context.get('task_instance')
    dag_id = ti.dag_id if ti else 'unknown_dag'
    task_id = ti.task_id if ti else 'unknown_task'
    log_url = ti.log_url if ti else '-'
    exception = str(context.get('exception', 'Unknown error'))[:300]
    exec_time = datetime.now(pytz.timezone(TZ)).strftime('%Y-%m-%d %H:%M:%S WIB')

    msg = (
        f'❌ *AIRFLOW PIPELINE FAILED*\n'
        f'• *DAG:* `{dag_id}`\n'
        f'• *Failed Task:* `{task_id}`\n'
        f'• *Time:* {exec_time}\n'
        f'• *Error:* `{exception}`\n'
        f'• *Log:* `{log_url}`'
    )
    send_telegram_message(ALERT_BOT_TOKEN, ALERT_CHAT_ID, msg)

if __name__ == '__main__':
    send_irrigation_recommendations()
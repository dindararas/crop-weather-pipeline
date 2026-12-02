"""
load_to_bq.py is used to load raw CSV data and parquet
Three dataset :
- crop.csv : this csv file is static data for crop information; will be ingested once in the beginning
- field_raw.parquet : full load from Google Sheets
- weather+soil parquet files : daily ingestion
"""

# import libraries
import os
import logging
from pathlib import Path
from dotenv import load_dotenv
from google.api_core.retry import Retry
from google.cloud import bigquery
from google.oauth2 import service_account  # GCP service account
import pandas as pd

# logging configuration
logging.basicConfig(
    level=logging.DEBUG,  # will display all the logging levels : DEBUG -> INFO -> WARNING -> ERROR -> CRITICAL
    format='%(asctime)s | %(levelname)s | %(message)s',
)  # format output: timestamp | DEBUG/INFO/WARNING/ERROR/CRITICAL | message
logger = logging.getLogger(__name__)

# set BASE directory and data directory
BASE_DIR = Path(__file__).resolve().parents[2]
DATA_DIR = BASE_DIR / 'data'
CREDENTIALS_PATH = BASE_DIR / 'gcp_key.json'

# load .env variables
load_dotenv(BASE_DIR / '.env')

GCP_PROJECT_ID = os.getenv('GCP_PROJECT_ID')

# Load mode : truncate and incremental
MODE_APPEND = bigquery.WriteDisposition.WRITE_APPEND
MODE_TRUNCATE = bigquery.WriteDisposition.WRITE_TRUNCATE

# configuration of retry mechanism for bigquery
bq_retry = Retry(
    # apply exponential backoff
    initial=1,
    maximum=30,
    multiplier=2,
    deadline=180,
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


def load_csv_to_bq(csv_path, bq_table_name, write_disposition=MODE_TRUNCATE):  # default to be mode truncate
    """
    function to load csv file to bigquery table
    Input :
    - csv_path : directory where csv files located
    - bq_table_name : intended bigquery table name

    Output :
    - table in Bigquery bronze dataset
    """
    if not csv_path.exists():
        logger.error(f'CSV file is not found at {csv_path}')
        raise FileNotFoundError(f'CSV file is not found at {csv_path}')

    client = get_bq_client()
    schema_update_options = (
        [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
        if write_disposition == MODE_APPEND
        else []
    )
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        autodetect=True,
        field_delimiter=';',
        write_disposition=write_disposition,
        schema_update_options=schema_update_options,  # incremental load
    )

    table_id = f'{GCP_PROJECT_ID}.bronze.{bq_table_name}'

    with open(csv_path, 'rb') as source_file:
        job = client.load_table_from_file(source_file, table_id, job_config=job_config)
    job.result(retry=bq_retry)  # waits for the job to complete

    logger.info(f'Successfully loaded CSV file into {table_id}')


def load_parquet_to_bq(parquet_path, bq_table_name, write_disposition=MODE_TRUNCATE, partition_col=None):
    """
    function to load parquet file to bigquery table
    Input :
    - parquet_path : directory where parquet files located
    - bq_table_name : intended bigquery table name

    Output :
    - table in Bigquery bronze dataset
    """
    if not parquet_path.exists():
        logger.warning(f'Parquet file is not found at {parquet_path}')
        return

    client = get_bq_client()
    table_id = f'{GCP_PROJECT_ID}.bronze.{bq_table_name}'

    if write_disposition == MODE_APPEND and partition_col:
        df = pd.read_parquet(parquet_path)
        if df.empty:
            logger.warning(f'Parquet file at {parquet_path} is empty')
            return

        # convert partition_col to UTC TIMESTAMP 
        df[partition_col] = pd.to_datetime(df[partition_col], utc=True)
        df['_partition_date'] = df[partition_col].dt.strftime('%Y%m%d')

        for part_date, df_part in df.groupby('_partition_date'):
            df_to_load = df_part.drop(columns=['_partition_date'])
            partition_table_id = f'{table_id}${part_date}'

            job_config = bigquery.LoadJobConfig(
                write_disposition=MODE_TRUNCATE,
                time_partitioning=bigquery.TimePartitioning(
                    type_=bigquery.TimePartitioningType.DAY,
                    field=partition_col,
                ),
            )

            job = client.load_table_from_dataframe(
                df_to_load, partition_table_id, job_config=job_config
            )
            job.result(retry=bq_retry)  # waits for the job to complete
            logger.info(f'Successfully overwrote partition {partition_table_id}')
        return

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        autodetect=True,
        write_disposition=write_disposition,
    )

    if partition_col:
        job_config.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field=partition_col,
        )

    with open(parquet_path, 'rb') as f:
        job = client.load_table_from_file(f, table_id, job_config=job_config)
    job.result(retry=bq_retry)  # waits for the job to complete
    logger.info(f'Successfully loaded parquet file into {table_id}')


# functions for task_id in airflow
def load_crop():
    # use default MODE_TRUNCATE because it will be ingested once
    load_csv_to_bq(DATA_DIR / 'crop.csv', 'stg_crop')


def load_field():
    load_parquet_to_bq(DATA_DIR / 'field_raw.parquet', 'stg_field', MODE_TRUNCATE)


def load_weather():
    load_parquet_to_bq(
        DATA_DIR / 'weather_daily_raw.parquet',
        'stg_weather_daily',
        MODE_APPEND,
        partition_col='time',
    )
    load_parquet_to_bq(
        DATA_DIR / 'weather_hourly_raw.parquet',
        'stg_weather_hourly',
        MODE_APPEND,
        partition_col='time',
    )


if __name__ == '__main__':
    load_crop()
    load_field()
    load_weather()
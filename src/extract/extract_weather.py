"""
extract_weather.py is used to fetch weather+soil data from OpenMeteo by using longitudes and latitudes from silver.silver_field
"""
# import libraries
import os
import argparse
import requests
import logging
from datetime import datetime, timedelta
import time
import pytz
import pandas as pd
from pathlib import Path
from google.api_core.retry import Retry
from google.cloud import bigquery
from google.oauth2 import service_account
from dotenv import load_dotenv

# set BASE directory and data directory
BASE_DIR = Path(__file__).resolve().parents[2]
DATA_DIR = BASE_DIR/'data'
CREDENTIALS_PATH = BASE_DIR / 'gcp_key.json' 

# load environment variables from .env
env_path = BASE_DIR / '.env'
if env_path.exists():
    load_dotenv(env_path)

GCP_PROJECT_ID = os.getenv('GCP_PROJECT_ID')

# logging configuration
logging.basicConfig(
    level=logging.DEBUG, # will display all the logging levels : DEBUG -> INFO -> WARNING -> ERROR -> CRITICAL
    format= '%(asctime)s | %(levelname)s | %(message)s') # format output: timestamp | DEBUG/INFO/WARNING/ERROR/CRITICAL | message
logger = logging.getLogger(__name__)

# there will be 2-grain-level for fetching data
# hourly :  "soil_temperature_6cm", "soil_moisture_3_to_9cm", "soil_moisture_9_to_27cm"
# daily :  "temperature_2m_max", "temperature_2m_min", "temperature_2m_mean", "precipitation_sum", "daylight_duration"
hourly_vars = ['soil_temperature_6cm', 'soil_moisture_3_to_9cm', 'soil_moisture_9_to_27cm']
daily_vars = ['temperature_2m_max', 'temperature_2m_min', 'temperature_2m_mean', 'precipitation_sum', 'daylight_duration']

# set timezone
TZ = 'Asia/Jakarta'

def is_transient_error(exception):
    """
    function to filter the transient error
    network/timeout error -> connection or read timeout
    408 -> request timeout
    429 -> rate limit
    5xx -> server error
    """
    if isinstance(exception, (requests.exceptions.ConnectionError, requests.exceptions.Timeout)):
        return True
    if isinstance(exception, requests.exceptions.HTTPError) and exception.response is not None :
        return exception.response.status_code in [408, 429, 500, 502, 503, 504]
    return False

# configuration of retry mechanism for bigquery and openmeteo
bq_retry = Retry(
    # apply exponential backoff
    initial=1, maximum=30, multiplier=2, 
    deadline=180
    )

openmeteo_retry = Retry(predicate=is_transient_error,
                        # apply exponential backoff
                        initial=1, maximum=30, multiplier=2, 
                        deadline=180 #total time 180s
                        )

def get_active_fields():
    """
    Function to get active field from silver.silver_field
    """
    if not CREDENTIALS_PATH.exists():
        raise FileNotFoundError(f'Service account key not found at : {CREDENTIALS_PATH}')
    
    credentials = service_account.Credentials.from_service_account_file(str(CREDENTIALS_PATH))
    client = bigquery.Client(credentials=credentials, project=GCP_PROJECT_ID)

    # extract data from silver.silver_field
    query = f"""
        SELECT
            id AS field_id
            , south_coordinate
            , west_coordinate
            , north_coordinate
            , east_coordinate
        FROM `{GCP_PROJECT_ID}.silver.silver_field`
        WHERE crop_name IS NOT NULL 
            AND harvest_date IS NULL
        --harvest_date IS NULL indicates that the field is still has planted crop
    """
    # convert to dataframe
    return client.query(query, retry=bq_retry).to_dataframe()

@openmeteo_retry
def extract_openmeteo(latitude, longitude, start_date=None, end_date=None) :
    """
    fetch openmeteo data for respective field (supports daily mode and backfill date range)
    """
    params = {
        'latitude' : latitude,
        'longitude' : longitude,
        'hourly' : ','.join(hourly_vars),
        'daily' : ','.join(daily_vars),
        'timezone' : TZ
        }

    if start_date and end_date :
        # switch to archive endpoint if start_date is older than 60 days
        cutoff_date = (datetime.now(pytz.timezone(TZ)).date() - timedelta(days=60)).strftime('%Y-%m-%d')
        url = 'https://archive-api.open-meteo.com/v1/archive' if start_date < cutoff_date else 'https://api.open-meteo.com/v1/forecast'
        params['start_date'] = start_date
        params['end_date'] = end_date
    else :
        url = 'https://api.open-meteo.com/v1/forecast'
        params['past_days'] = 1
        params['forecast_days'] = 1

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()

def main(start_date=None, end_date=None):
    daily_output_path = DATA_DIR/'weather_daily_raw.parquet'
    hourly_output_path = DATA_DIR/'weather_hourly_raw.parquet'

    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # remove the file from previous process, so it will not load data into BQ if there's no active field
    for file_path in (daily_output_path, hourly_output_path):
        if file_path.exists() :
            file_path.unlink()

    # fetch active field from silver layer
    df = get_active_fields()

    if df.empty:
        logger.info('No active fields at this moment')
        return 
   
    all_daily_data = []
    all_hourly_data = []

    # loop through the df to fetch data for each field
    for idx, row in df.iterrows():
        field_id = row['field_id']

        # for extracting weather data, mid point of latitudes and longitudes will be used
        latitude = (row['south_coordinate'] + row['north_coordinate']) / 2
        longitude = (row['west_coordinate'] + row['east_coordinate']) / 2

        logger.info(f'Fetching weather data for {field_id}...')


        try :
            data = extract_openmeteo(latitude, longitude, start_date=start_date, end_date=end_date)
            
            # extract daily data
            if 'daily' in data:
                df_daily = pd.DataFrame(data['daily'])
                # add other columns : time, field_id, and ingested_at 
                df_daily['time'] = pd.to_datetime(df_daily['time'])
                df_daily['field_id'] = field_id
                df_daily['ingested_at'] = pd.Timestamp.now(tz=TZ)

                all_daily_data.append(df_daily)
            else :
                logger.warning(f'Missing daily data in {field_id}')

            # extract hourly data
            if 'hourly' in data:
                df_hourly = pd.DataFrame(data['hourly'])
                # add other columns : time, field_id, and ingested_at 
                df_hourly['time'] = pd.to_datetime(df_hourly['time'])
                df_hourly['field_id'] = field_id
                df_hourly['ingested_at'] = pd.Timestamp.now(tz=TZ)

                all_hourly_data.append(df_hourly)
            else :
                logger.warning(f'Missing hourly data in {field_id}')

        except requests.exceptions.RequestException as e:
            logger.error(f'Request error for {field_id}: {e}')                    
            raise 

        # give time break for fetching data
        time.sleep(2) # 2 seconds

    # concat all the data and save it to parquet
    if all_daily_data:
        df_daily_final = pd.concat(all_daily_data, ignore_index=True)
        df_daily_final.to_parquet(daily_output_path, index=False)
        logger.info('Saving daily data...')
    else :
        logger.warning('There is no daily data to be saved')

    if all_hourly_data:
        df_hourly_final = pd.concat(all_hourly_data, ignore_index=True)
        df_hourly_final.to_parquet(hourly_output_path, index=False)
        logger.info('Saving hourly data...')
    else :
        logger.warning('There is no hourly data to be saved')

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Extract OpenMeteo weather and soil data')
    parser.add_argument('--start-date', type=str, default=None, help='Backfill start date (YYYY-MM-DD)')
    parser.add_argument('--end-date', type=str, default=None, help='Backfill end date (YYYY-MM-DD)')
    args = parser.parse_args()

    main(start_date=args.start_date, end_date=args.end_date)
'''
extract_gsheet.py is used to extract Google Spreadsheet
and save it as parquet file for Bigquery bronze ingestion
'''
import os
import logging
from pathlib import Path
import pandas as pd
import gspread
from gspread.exceptions import APIError
import requests
from google.api_core.retry import Retry
from dotenv import load_dotenv

load_dotenv()
# logging configuration
logging.basicConfig(
    level=logging.DEBUG, # will display all the logging levels : DEBUG -> INFO -> WARNING -> ERROR -> CRITICAL
    format= '%(asctime)s | %(levelname)s | %(message)s') # format output: timestamp | DEBUG/INFO/WARNING/ERROR/CRITICAL | message
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parents[2]
DATA_DIR = BASE_DIR / 'data'
CREDENTIALS_PATH = BASE_DIR / 'gcp_key.json'

# take gsheet id from .env
GSHEET_URL = os.getenv('GSHEET_URL')
SHEET_NAME = os.getenv('GSHEET_SHEET_NAME')

# set timezone
TZ = 'Asia/Jakarta'

def is_transient_error(exception):
    """
    function to filter the transient error
    408 -> request timeout
    429 -> rate limit
    5xx -> server error
    """
    if isinstance(exception, APIError) :
        return exception.response.status_code in [408, 429, 500, 502, 503, 504]
    return False

retry = Retry(predicate=is_transient_error,
              # apply exponential backoff
               initial=1, maximum=30, multiplier=2, 
               deadline=180 #total time 180s
               )
@retry
def extract_sheet_data(sheet_url, worksheet_name, credentials_path) :
    if not credentials_path.exists():
        raise FileNotFoundError(f'Service account key not found at: {credentials_path}')
    # extract gsheet data
    gc = gspread.service_account(filename=str(credentials_path))
    worksheet = gc.open_by_url(sheet_url).worksheet(worksheet_name)
    return worksheet.get_all_records()

def main() :
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    output_path = DATA_DIR / 'field_raw.parquet'

    logger.info('Fetching field data from Google Sheets...')
    data = extract_sheet_data(GSHEET_URL, SHEET_NAME, CREDENTIALS_PATH) 

    df = pd.DataFrame(data)

    # drop missing values
    df = df.replace(r'^\s*$', pd.NA, regex=True)
    df = df.dropna(subset=['field_id'])

    # make sure data types
    for col in ['south', 'west', 'north', 'east', 'area_m2']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col].astype(str).str.replace(',', '.', regex=False), errors='coerce')

    for col in ['field_id', 'crop', 'planting_date', 'growth_stage', 'harvest_date', 'updated_at']:
        if col in df.columns:
            df[col] = df[col].astype(str)

    df['ingested_at'] = pd.Timestamp.now(tz=TZ)
    df.to_parquet(output_path, index=False) # save to parquet
    

if __name__ == '__main__' :
    main()

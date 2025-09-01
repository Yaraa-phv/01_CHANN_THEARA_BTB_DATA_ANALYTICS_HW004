"""
ETL Pipeline for Weather Data
Extract from OpenWeatherMap API -> Transform -> Load to S3
"""

from datetime import datetime, timedelta
import pandas as pd
import os
import requests
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.exceptions import AirflowException

# Set up logging for debug, show info, error
logger = logging.getLogger(__name__)

# Configuration
API_KEY = os.environ.get('OPENWEATHER_API_KEY')
LAT = 11.5625
LON = 104.916
BUCKET_NAME = 'my-openweather-h4-bucket' 

# Validate API key
if not API_KEY:
    raise ValueError("OPENWEATHER_API_KEY not found. Please check environment variables.")

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# TASK 1 : Extract Function for PythonOperator
def extract_weather_data(**kwargs):
    """Extract weather data from OpenWeatherMap API"""

    base_url = "https://api.openweathermap.org/data/2.5/weather"
    params = {
        'lat': LAT,
        'lon': LON,
        'appid': API_KEY,
        'units': 'metric'
    }
    
    try:
        logger.info("Requesting weather data from API")
        response = requests.get(base_url, params=params)
        response.raise_for_status()
        
        data = response.json()
        if 'main' not in data:
            raise AirflowException("Key 'main' not found in API response")
        
        # Push data to XCom for next task
        kwargs['ti'].xcom_push(key='weather_data', value=data)
        logger.info("Successfully extracted weather data")
        
    except requests.exceptions.RequestException as e:
        logger.error(f"API request failed: {e}")
        raise AirflowException(f"Error requesting data from API: {e}")


# TASK 2 : Transform and Convert to CSV Format
def transform_weather_data(**kwargs):
    """Transform weather data and convert to CSV format"""
    ti = kwargs['ti']
    
    # Pull data from previous task
    weather_json = ti.xcom_pull(task_ids='extract_weather_data', key='weather_data')
    
    if not weather_json:
        raise AirflowException("No data received from extract_weather_data task")
    
    # Prepare data for transformation
    city_name = weather_json.get("name", "Phnom Penh")
    weather_info = weather_json["weather"][0]
    main_info = weather_json["main"]
    wind_info = weather_json["wind"]
    sys_info = weather_json["sys"]
    
    # Create structured data
    weather_data = {
        "City": [city_name],
        "Description": [weather_info["description"]],
        "Temperature (C)": [main_info["temp"]],
        "Feels Like (C)": [main_info["feels_like"]],
        "Temp Min (C)": [main_info["temp_min"]],
        "Temp Max (C)": [main_info["temp_max"]],
        "Pressure": [main_info["pressure"]],
        "Humidity": [main_info["humidity"]],
        "Wind Speed": [wind_info["speed"]],
        "Time of Record": [datetime.fromtimestamp(weather_json["dt"]).strftime("%Y-%m-%d %H:%M:%S")],
        "Sunrise": [datetime.fromtimestamp(sys_info["sunrise"]).strftime("%Y-%m-%d %H:%M:%S")],
        "Sunset": [datetime.fromtimestamp(sys_info["sunset"]).strftime("%Y-%m-%d %H:%M:%S")],
    }

    # Convert to DataFrame and then to CSV
    df = pd.DataFrame(weather_data)
    csv_data = df.to_csv(index=False)
    
    # Push transformed data to XCom
    ti.xcom_push(key='transformed_data', value=csv_data)
    logger.info("Successfully transformed weather data to CSV")


# TASK 3 : Load transtormed data to S3 Bucket
def load_weather_data_to_s3(**kwargs):
    """Load transformed data to S3 bucket"""
    ti = kwargs['ti']
    
    # Pull transformed data from XCom
    csv_data = ti.xcom_pull(task_ids='transform_weather_data', key='transformed_data')
    
    if not csv_data:
        raise AirflowException("No data received from transform_weather_data task")
    
    # Initialize S3 hook and upload data
    s3_hook = S3Hook(aws_conn_id='aws_default')
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    s3_filename = f'weather_phnom_penh_{timestamp}.csv'
    
    s3_hook.load_string(
        string_data=csv_data,
        key=s3_filename,
        bucket_name=BUCKET_NAME,
        replace=True
    )
    
    logger.info(f"Successfully uploaded {s3_filename} to S3 bucket {BUCKET_NAME}")


# Define the DAG
with DAG(
    'weather_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for OpenWeatherMap API to S3',
    schedule_interval='@daily',
    start_date=datetime(2025, 9, 1),
    catchup=False,
    tags=['weather', 'etl', 's3'],
) as dag:

    # Define tasks
    extract_task = PythonOperator(
        task_id='extract_weather_data',
        python_callable=extract_weather_data,
        provide_context=True,
    )

    transform_task = PythonOperator(
        task_id='transform_weather_data',
        python_callable=transform_weather_data,
        provide_context=True,
    )

    load_task = PythonOperator(
        task_id='load_weather_data_to_s3',
        python_callable=load_weather_data_to_s3,
        provide_context=True,
    )

    # Set task dependencies
    extract_task >> transform_task >> load_task
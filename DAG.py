'''
This program created to automate, transform, and load data from PostgreSQL and post it to ElasticSearch. 
The dataset used is Superstore sales report from year 2014-2017.
'''

import datetime as dt
from datetime import timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd
import psycopg2 as db
from elasticsearch import Elasticsearch

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Default arguments for the DAG
default_args = {
    'owner': 'waskitha',
    'start_date': dt.datetime(2024, 11, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def data_fetching():
    '''
    This function used to fetch data from postgreSQL
    '''
    conn_string = "dbname='airflow' host='postgres' user='airflow' password='airflow' port='5432'"
    
    try:
        conn = db.connect(conn_string)
    except db.Error as e:
        logger.error(f"Error: {e}")
        return

    try:
        df = pd.read_sql("SELECT * FROM public.table_m3", conn)
        df.to_csv('/opt/airflow/dags/data_raw.csv', index=False)
    except Exception as e:
        logger.error(f"Error: {e}")
    finally:
        conn.close()

def data_cleaning():
    '''
    This function used to clean the raw data, process will be as follow
    - Opening data;
    - Drop duplicate;
    - Set date as datetime;
    - Lowercase and strip all non-word character from columns name;
    - Drop all rows with missing value;
    - Save data;
    '''
    try:
        df = pd.read_csv('/opt/airflow/dags/data_raw.csv')
    except FileNotFoundError:
        logger.error("File not found")
        return
    
    # drop duplicate data
    df = df.drop_duplicates()

    # strip() → erase whitespace
    # lower() → make all string lowercase
    # str.replace(' ', '_') → replace all space with '_'
    # str.replace(r'\W', '', regex=True) → delete all non-word character
    df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_').str.replace(r'\W', '', regex=True)

    # Delete rows with missing value
    df.dropna(inplace=True)

    df.to_csv('/opt/airflow/dags/data_clean.csv', index=False)

def data_posting():
    es = Elasticsearch([{'host': 'elasticsearch', 'port': 9200}])

    df_clean = pd.read_csv('/opt/airflow/dags/data_clean.csv')

    for i, row in df_clean.iterrows():
        doc = row.to_json()
        es.index(index="superstore", body=doc)

    logger.info("Data stored to Elasticsearch")

# DAG definition
with DAG('DAG',
         default_args=default_args,
         schedule_interval='10-30/10 9 * * 6',
         catchup=False
         ) as dag:
    
    fetch_data_task = PythonOperator(
        task_id='fetch_data_task',
        python_callable = data_fetching
    )

    cleaning_data = PythonOperator(
        task_id='cleaning_data',
        python_callable = data_cleaning
    )

    post_elastic_search = PythonOperator(
        task_id='post_elastic_search',
        python_callable = data_posting
    )

# Set task dependency
fetch_data_task >> cleaning_data >> post_elastic_search


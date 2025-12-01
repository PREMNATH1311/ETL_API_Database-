from airflow import DAG

from airflow.providers.http.operators.http import HttpOperator

from airflow.sdk import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import json
default_args = {
    "start_date": datetime(2024, 1, 1)}
# Define the DAG
with DAG(
    dag_id='nasa_apod_etl',
    default_args=default_args,
    schedule='@daily',
    catchup=False,
    # tags=['nasa', 'apod', 'etl'],
) as dag:
    # create the table if it donesn't exist
    
    @ task
    def create_table():
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS apod_data (
            id SERIAL PRIMARY KEY,
            title VarCHAR(255),
            media_type VarCHAR(50),
            url TEXT,
            date DATE,
            explanation TEXT
        );
        """
        pg_hook = PostgresHook(postgres_conn_id='my_postgres_connection')
        
        pg_hook.run(create_table_sql)
    
    # extract data from NASA APOD API
    extract_apod_data = HttpOperator(
        task_id='extract_apod_data',
        http_conn_id='nasa_apod_api',# connection ID defined in airflow for NASA API
        endpoint='planetary/apod',  # NASA APOD endpoint
        method='GET',
        data={"api_key": "{{ conn.nasa_apod_api.extra_dejson.api_key }}"},# API key from connection extra field
        response_filter=lambda response: response.json(),
        # do_xcom_push=True,
    )
    
    # Transform the data
    @ task
    def transform_data(response):
        apod_data = {
            'title': response.get('title', ''),
            'media_type': response.get('media_type', ''),
            'url': response.get('url', ''), 
            'date': response.get('date', ''),
            'explanation': response.get('explanation', '')
        }
        return apod_data
    
    
    # load the data into postgres sql
    @ task
    def load_data(apod_data):
        insert_sql = """
        INSERT INTO apod_data (title, media_type, url, date, explanation)
        VALUES (%s, %s, %s, %s, %s);
        """
        pg_hook = PostgresHook(postgres_conn_id='my_postgres_connection')
        pg_hook.run(insert_sql, parameters=(
            apod_data['title'],
            apod_data['media_type'],
            apod_data['url'],
            apod_data['date'],
            apod_data['explanation']
        ))
    
    
    # define the task dependencies
    # Extract
    create_table()>> extract_apod_data 
    api_response=extract_apod_data.output
    # Transform
    transformed_data = transform_data(api_response)
    #load
    load_data(transformed_data)
    
        
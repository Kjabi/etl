from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import task
from datetime import datetime, timedelta
import requests
import json

longitude = -122.4194
latitude = 37.7749  
POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
}

with DAG(dag_id='weather_etl_pipeline',
         default_args=default_args,
         schedule='@daily',
         catchup=False) as dag:

    @task
    def extract_weather_data():
        #https://api.open-meteo.com//v1/forecast?latitude=37.7749&longitude=-122.4194&current_weather=true
        " Extract weather data from Open-meteo using Airflow Connection "
        http_hook = HttpHook(method='GET', http_conn_id='open_meteo_api')
        endpoint = f'/v1/forecast?latitude={latitude}&longitude={longitude}&current_weather=true'
        response=http_hook.run(endpoint)

        if response.status_code==200:
            return response.json()
        else:
            raise Exception(f'Fail to fetch weather data :{response.status_code}')
    @task
    def transform_weather_data(weather_data):
        " Transform the weather data to match the database schema "
        current_weather = weather_data.get('current_weather', {})
        transformed_data = {
            'latitude': latitude,
            'longitude': longitude,
            'temperature': current_weather.get('temperature'),
            'windspeed': current_weather.get('windspeed'),
            'winddirection': current_weather.get('winddirection'),
            'weathercode': current_weather.get('weathercode'),
            'time': current_weather.get('time')
        }
        return transformed_data
    @task
    def load_weather_data(transformed_data):
        """Load the transformed weather data into PostgreSQL database """
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()
        cursor.execute("""
Create table if not exists weather_data (
    id SERIAL PRIMARY KEY,
    latitude FLOAT,
    longitude FLOAT,
    temperature FLOAT,
    windspeed FLOAT,
    winddirection FLOAT,
    weathercode INT,
    time TIMESTAMP default current_timestamp
)
""")
        insert_query = """
INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode, time)
VALUES (%s, %s, %s, %s, %s, %s, %s)
"""
        cursor.execute(insert_query, (transformed_data['latitude'],
            transformed_data['longitude'],
            transformed_data['temperature'],
            transformed_data['windspeed'],
            transformed_data['winddirection'],
            transformed_data['weathercode'],
            transformed_data['time']
        ))
        conn.commit()
        cursor.close()
        conn.close()

    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)




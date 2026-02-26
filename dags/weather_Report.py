from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import csv
import os

# Replace with your OpenWeatherMap API key
API_KEY = "0ee925514cdbfbb7e67f693987f13509"
CITY = "Guntur"
BASE_URL = "http://api.openweathermap.org/data/2.5/weather"

def fetch_weather_data():
    params = {
        "q": CITY,
        "appid": API_KEY,
        "units": "metric"
    }

    response = requests.get(BASE_URL, params=params)
    data = response.json()

    if response.status_code != 200:
        raise Exception("Failed to fetch weather data")

    weather_info = {
        "city": data["name"],
        "temperature": data["main"]["temp"],
        "humidity": data["main"]["humidity"],
        "description": data["weather"][0]["description"],
        "timestamp": datetime.now()
    }

    file_path = "/tmp/weather_data.csv"
    file_exists = os.path.isfile(file_path)

    with open(file_path, mode="a", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=weather_info.keys())

        if not file_exists:
            writer.writeheader()

        writer.writerow(weather_info)

    print("Weather data saved to CSV successfully!")

def print_success():
    print("DAG executed successfully! 🎉")

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 1,
}

with DAG(
    dag_id="weather_data_pipeline",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    description="Fetch weather data from API and save as CSV",
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_weather",
        python_callable=fetch_weather_data,
    )

    success_task = PythonOperator(
        task_id="success_message",
        python_callable=print_success,
    )

    fetch_task >> success_task
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta, date
import requests
import psycopg2

# ---- Config ----
API_KEY = "70b920b6f787da926045598fbfc12ba0"  # use your API key
CITIES = ["Colombo", "Kandy", "Galle", "Jaffna"]

URL_TEMPLATE = "http://api.openweathermap.org/data/2.5/weather?q={city}&appid={api_key}&units=metric"

DB_PARAMS = {
    "host": "host.docker.internal",   # important for Docker to connect to pgAdmin/Postgres
    "database": "weather_data",
    "user": "postgres",
    "password": "amoda2000"
}

# ---- ETL Functions ----
def extract(city):
    url = URL_TEMPLATE.format(city=city, api_key=API_KEY)
    response = requests.get(url)
    data = response.json()
    return {
        "city": city,
        "temperature": data["main"]["temp"],
        "humidity": data["main"]["humidity"],
        "wind_speed": data["wind"]["speed"],
        "date": date.today()
    }

def load(data):
    conn = psycopg2.connect(**DB_PARAMS)
    cur = conn.cursor()
    insert_query = """
        INSERT INTO daily_weather (city, temperature, humidity, wind_speed, date)
        VALUES (%s, %s, %s, %s, %s);
    """
    cur.execute(insert_query, (data["city"], data["temperature"], data["humidity"], data["wind_speed"], data["date"]))
    conn.commit()
    cur.close()
    conn.close()

def etl_task():
    for city in CITIES:
        weather_data = extract(city)
        load(weather_data)
        print("Inserted:", weather_data)

# ---- Airflow DAG ----
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "weather_etl_dag",
    default_args=default_args,
    description="Daily Weather ETL Pipeline",
    schedule_interval=timedelta(days=1),  # run daily
    start_date=datetime(2025, 9, 9),
    catchup=False,
) as dag:

    run_etl = PythonOperator(
        task_id="run_weather_etl",
        python_callable=etl_task
    )

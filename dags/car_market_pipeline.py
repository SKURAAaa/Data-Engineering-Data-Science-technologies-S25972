from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import os

#Ścieżka
BASE_PATH = r"C:\Users\Kacper\PycharmProjects\Data-Engineering-Data-Science-technologies-S25972"
RAW_DATA_PATH = os.path.join(BASE_PATH, "data", "raw")
SCRIPT_PATH = os.path.join(BASE_PATH, "scripts", "spark_processing.py")

default_args = {
    'owner': 'student',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 0,
}


def validate_file_exists():
    file_path = os.path.join(RAW_DATA_PATH, "vehicles.csv")
    if not os.path.exists(file_path):
        raise FileNotFoundError("Błąd: Plik vehicles.csv nie został znaleziony!")

    size_mb = os.path.getsize(file_path) / (1024 * 1024)
    if size_mb < 100:
        raise ValueError(f"Błąd: Plik jest za mały ({size_mb:.2f} MB). Pobieranie nieudane.")
    print(f"Walidacja OK. Rozmiar pliku: {size_mb:.2f} MB")


with DAG(
        'car_market_pipeline',
        default_args=default_args,
        description='Pipeline ETL: Kaggle -> Spark -> Snowflake',
        schedule_interval='@once',
        start_date=days_ago(1),
        catchup=False,
) as dag:
    #Pobieranie danych
    download_data = BashOperator(
        task_id='download_kaggle_data',
        bash_command=f'kaggle datasets download -d austinreese/craigslist-carstrucks-data -p "{RAW_DATA_PATH}" --unzip --force || echo "Kaggle download failed, checking local file..."',
    )

    #Walidacja
    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_file_exists,
    )

    #Przetwarzanie Spark (Distributed Processing)
    run_spark = BashOperator(
        task_id='run_spark_processing',
        bash_command=f'python "{SCRIPT_PATH}"',
    )

    download_data >> validate_data >> run_spark
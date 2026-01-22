from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import IntegerType, FloatType
import os
import sys

sys.stdout.reconfigure(encoding='utf-8')

# Ścieżki
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT_FILE = os.path.join(BASE_DIR, "data", "raw", "vehicles.csv")
OUTPUT_DIR = os.path.join(BASE_DIR, "data", "processed")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "clean_cars_data.csv")


def run_spark_job():
    print("URUCHAMIAM SPARKA")


    spark = SparkSession.builder \
        .appName("CarMarketProcessing") \
        .master("local[1]") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.sql.ansi.enabled", "false") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()

    print(f"Wczytuję plik: {INPUT_FILE}")

    try:
        # Odczyt bez inferSchema
        df = spark.read.option("header", "true").csv(INPUT_FILE)
    except Exception as e:
        print(f"BŁĄD ODCZYTU: {e}")
        spark.stop()
        return

    print("CZYSZCZENIE DANYCH")

    df_casted = df.withColumn("price", col("price").cast(FloatType())) \
        .withColumn("year", col("year").cast(IntegerType())) \
        .withColumn("odometer", col("odometer").cast(IntegerType()))

    #FILTROWANIE
    df_clean = df_casted.filter(
        col("price").isNotNull() &
        col("year").isNotNull() &
        col("odometer").isNotNull() &
        (col("price") > 500) &
        (col("price") < 500000)
    )

    #TRANSFORMACJA
    df_final = df_clean.withColumn("vehicle_age", lit(2026) - col("year"))

    #Wybór kolumn
    df_export = df_final.select(
        "manufacturer", "model", "year", "price", "odometer", "vehicle_age", "fuel", "condition"
    ).fillna({'manufacturer': 'unknown', 'condition': 'unknown', 'fuel': 'other'})

    #ZAPIS
    print(f"Zapisuję wynik do: {OUTPUT_FILE}")

    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)

    try:
        pdf = df_export.limit(50000).toPandas()
        pdf.to_csv(OUTPUT_FILE, index=False)
        print(f"--- SUKCES: Zapisano {len(pdf)} wierszy! ---")
    except Exception as e:
        print(f"Błąd przy zapisie: {e}")

    spark.stop()


if __name__ == "__main__":
    run_spark_job()
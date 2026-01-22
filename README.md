# Capstone Project: US Used Cars Market Analysis

## Goal
End-to-end data pipeline analyzing the US used car market to identify brand value segments and depreciation trends. The project ingests raw data from Kaggle, processes it using Apache Spark, and performs final analytics in Snowflake.

## 1. Chosen Technologies
* **Orchestration:** Apache Airflow (Automated pipeline management)
* **Processing:** Apache Spark (High-volume data cleaning and transformation)
* **Analytics:** Snowflake (Data warehousing and business metrics)

## 2. Dataset
* **Name:** Used Cars Dataset (Craigslist Data)
* **Source:** [Kaggle Link](https://www.kaggle.com/datasets/austinreese/craigslist-carstrucks-data)
* **Description:** Over 400k records of used vehicles including price, manufacturer, model, and odometer readings.
* **Authentication:** Downloaded automatically via Kaggle API token.

## 3. Architecture

```text
[Kaggle API] -> (Airflow: Ingest) -> [Local Raw Data] 
                                          |
                                          v
                                 (Spark: Process) -> [Clean CSV]
                                          |
                                          v
                                 (Snowflake: Load & Analyze) -> [Final Report]
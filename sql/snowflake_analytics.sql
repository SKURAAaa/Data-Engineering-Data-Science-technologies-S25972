CREATE DATABASE IF NOT EXISTS CAR_PROJECT;
USE DATABASE CAR_PROJECT;
CREATE SCHEMA IF NOT EXISTS ANALYTICS;
USE SCHEMA ANALYTICS;

CREATE OR REPLACE TABLE RAW_CARS (
    manufacturer STRING,
    model STRING,
    year INT,
    price FLOAT,
    odometer INT,
    vehicle_age INT,
    fuel STRING,
    condition STRING
);
USE DATABASE CAR_PROJECT;
USE SCHEMA ANALYTICS;

--Tworzenie widoku analitycznego (Metryki: Ilość, Średnia cena, Średni wiek)
CREATE OR REPLACE VIEW BRAND_MARKET_REPORT AS
SELECT
    manufacturer,
    COUNT(*) as total_cars,               -- Metryka 1: Podaż aut
    ROUND(AVG(price), 2) as avg_price,    -- Metryka 2: Średnia cena
    ROUND(AVG(vehicle_age), 1) as avg_age,-- Metryka 3: Średni wiek
    CASE
        WHEN AVG(price) > 35000 THEN 'Premium'
        WHEN AVG(price) BETWEEN 15000 AND 35000 THEN 'Mid-Range'
        ELSE 'Economy'
    END as market_segment
FROM RAW_CARS
WHERE manufacturer != 'unknown'
GROUP BY manufacturer
HAVING count(*) > 100                     -- Odsiewamy mało popularne marki
ORDER BY avg_price DESC;

SELECT * FROM BRAND_MARKET_REPORT LIMIT 20;
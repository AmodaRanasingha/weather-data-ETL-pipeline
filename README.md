# Weather Data ETL Pipeline ☁️

## Overview
This project collects daily weather data for Sri Lankan cities (Colombo, Kandy, Galle, Jaffna) using the OpenWeather API, stores it in PostgreSQL with Apache Airflow, and visualizes insights in Power BI.

## Tools
- Apache Airflow (ETL orchestration)
- PostgreSQL (Database)
- Docker (Containerization)
- Power BI (Visualization)

## Workflow
1. Extract → Weather API
2. Transform → Clean/structure data
3. Load → PostgreSQL
4. Visualize → Power BI Dashboard

## Dashboard
- City-wise temperature & humidity trends
- Daily weather insights
- Interactive filters (City, Date)

## How to Run
1. Clone repo
2. Start Airflow with Docker
3. Trigger DAG in Airflow UI
4. Open Power BI dashboard


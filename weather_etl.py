from __future__ import annotations
import os
import pandas as pd
import requests
from airflow import DAG
from airflow.decorators import task
from airflow.utils.dates import days_ago

DATA_DIR = "/opt/airflow/data"
BASE_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=-34.61&longitude=-58.38"
    "&daily=temperature_2m_max,temperature_2m_min,precipitation_sum"
    "&timezone=America%2FArgentina%2FBuenos_Aires"
)

default_args = {"owner": "diego", "retries": 1}

with DAG(
    dag_id="weather_etl_csv",
    description="ETL real: Open-Meteo -> Pandas -> CSV",
    start_date=days_ago(1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["demo", "real-api", "csv"],
) as dag:

    @task
    def extract() -> dict:
        r = requests.get(BASE_URL, timeout=30)
        r.raise_for_status()
        return r.json()

    @task
    def transform(payload: dict) -> str:
        daily = payload.get("daily", {})
        df = pd.DataFrame({
            "date": daily.get("time", []),
            "tmax": daily.get("temperature_2m_max", []),
            "tmin": daily.get("temperature_2m_min", []),
            "precip": daily.get("precipitation_sum", []),
        })
        if df.empty:
            raise ValueError("Open-Meteo devolvió estructura vacía")

        df["date"] = pd.to_datetime(df["date"]).dt.date
        df = df[["date", "tmax", "tmin", "precip"]]

        df_month = (
            pd.DataFrame(df, copy=True)
            .assign(month=lambda x: pd.to_datetime(x["date"]).values.astype("datetime64[M]"))
            .groupby("month", as_index=False)
            .agg(tmax_avg=("tmax", "mean"),
                 tmin_avg=("tmin", "mean"),
                 precip_sum=("precip", "sum"))
        )

        os.makedirs(DATA_DIR, exist_ok=True)
        daily_path = os.path.join(DATA_DIR, "weather_daily.csv")
        monthly_path = os.path.join(DATA_DIR, "weather_monthly.csv")
        df.to_csv(daily_path, index=False)
        df_month.to_csv(monthly_path, index=False)
        return f"{daily_path};{monthly_path}"

    @task
    def log_paths(paths: str) -> str:
        daily_path, monthly_path = paths.split(";")
        print("[OK] CSV generados:")
        print(f" - {daily_path}")
        print(f" - {monthly_path}")
        return paths

    @task
    def notify_ntfy(paths: str):
        topic = "notificaciones-diego"
        titulo = "✅ Script ejecutado"
        descripcion = "El ETL de clima generó los CSV correctamente."
        mensaje = f"{titulo}\n\n{descripcion}\n\n{paths}"
        requests.post(f"https://ntfy.sh/{topic}", data=mensaje.encode("utf-8"), timeout=10)

    p = transform(extract())
    notify_ntfy(log_paths(p))

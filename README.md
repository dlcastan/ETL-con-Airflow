# Airflow Minimal Weather ETL

Pipeline  **Airflow (Docker + SQLite)** que descarga el pronóstico
diario de **Open-Meteo** para Buenos Aires, lo transforma con Pandas y genera
archivos CSV listos para análisis. Al finalizar, envía una notificación a
[ntfy.sh](https://ntfy.sh) para confirmar la ejecución.

---

## Proceso

- **Extract**  
  Llama al API público de Open-Meteo (no requiere API key) para obtener:
  - Temperatura máxima
  - Temperatura mínima
  - Precipitación diaria

- **Transform**  
  Convierte el JSON en:
  - `weather_daily.csv` – Datos diarios
  - `weather_monthly.csv` – Promedios de temperaturas y suma de precipitaciones
    por mes

- **Load**  
  Guarda los CSV en el volumen `./data`.

- **Notify**  
  Envía un aviso con el resultado.

---

## Estructura del proyecto

```bash
airflow-minimal-weather/
├── dags/
│ └── weather_etl.py # DAG principal
├── docker-compose.yml # Configuración del contenedor
└── README.md
   ```


Los archivos CSV generados aparecerán en `./data/` dentro del host.

---

## Puesta en marcha


1. **Levantar el stack:**:
   ```bash
    docker compose up --build
   ```

2. **Abrir Airflow**:

    Abrí http://localhost:8080

    Usuario: admin  |  Contraseña: admin


3. **Ejecutar Airflow**:

* En la interfaz de Airflow:
* Activá la DAG weather_etl_csv
* Forzá un Trigger DAG si querés correrla en el momento.



## Autor
Desarrollado por Diego Lopez Castan

## Licencia
Uso libre para fines educativos y personales.
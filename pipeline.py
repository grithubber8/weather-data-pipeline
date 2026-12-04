"""Weather ETL: Open-Meteo API -> PostgreSQL."""
import logging
import math
import os
import random
import time

import pandas as pd
import psycopg2
import requests
from dotenv import load_dotenv
from psycopg2.extras import execute_values

CITIES = {
    "Nantes": (47.2184, -1.5536),
    "Casablanca": (33.5731, -7.5898),
}
API_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARIABLES = "temperature_2m,precipitation,wind_speed_10m"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pipeline")


def extract(latitude, longitude):
    """Call the API and return the raw JSON as a Python dictionary."""
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": HOURLY_VARIABLES,
        "past_days": 7,
        "timezone": "GMT",
    }
    response = requests.get(API_URL, params=params, timeout=30)
    response.raise_for_status()
    return response.json()


RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def _is_transient(error):
    """True for failures that may disappear on their own: network trouble or a busy server."""
    if isinstance(error, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(error, requests.HTTPError) and error.response is not None:
        return error.response.status_code in RETRYABLE_STATUS_CODES
    return False


def with_retries(func, *args, attempts=4, base_delay=1.0, sleep=time.sleep, **kwargs):
    """Call func(*args, **kwargs); on a transient failure wait and try again.

    The wait doubles each time (1 s, 2 s, 4 s ...) plus a little random jitter, so many
    clients that failed together do not all retry at the same instant. Errors that retrying
    cannot fix (for example 404 Not Found) are raised immediately.
    """
    for attempt in range(1, attempts + 1):
        try:
            return func(*args, **kwargs)
        except requests.RequestException as error:
            if attempt == attempts or not _is_transient(error):
                raise
            delay = base_delay * 2 ** (attempt - 1) + random.uniform(0, 0.5)
            log.warning("Attempt %d/%d failed (%s); retrying in %.1f s",
                        attempt, attempts, type(error).__name__, delay)
            sleep(delay)


def transform(raw, city):
    """Turn raw JSON into a clean table that matches the database columns."""
    df = pd.DataFrame(raw["hourly"]).rename(
        columns={
            "time": "observed_at",
            "temperature_2m": "temperature_c",
            "precipitation": "precipitation_mm",
            "wind_speed_10m": "wind_speed_kmh",
        }
    )
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True)
    df.insert(0, "city", city)

    # Force the measurement columns to numbers: a column of only nulls would otherwise
    # stay as text-like "None" values and crash the range checks below.
    measures = ["temperature_c", "precipitation_mm", "wind_speed_kmh"]
    df[measures] = df[measures].apply(pd.to_numeric, errors="coerce")

    # Keep only hours that have already happened (the API also returns forecasts).
    df = df[df["observed_at"] <= pd.Timestamp.now(tz="UTC")]

    # Quality checks: drop empty rows, then reject impossible values.
    df = df.dropna(subset=measures, how="all")
    bad = (
        (df["temperature_c"] < -60) | (df["temperature_c"] > 60)
        | (df["precipitation_mm"] < 0) | (df["wind_speed_kmh"] < 0)
    )
    if bad.any():
        log.warning("%s: dropping %d rows with impossible values", city, int(bad.sum()))
        df = df[~bad]
    return df.reset_index(drop=True)


def _none_if_nan(value):
    return None if value is None or (isinstance(value, float) and math.isnan(value)) else value


def load(df, connection):
    """Insert rows; if a (city, observed_at) already exists, update it instead."""
    rows = [
        (
            r.city,
            r.observed_at.to_pydatetime(),
            _none_if_nan(r.temperature_c),
            _none_if_nan(r.precipitation_mm),
            _none_if_nan(r.wind_speed_kmh),
        )
        for r in df.itertuples(index=False)
    ]
    sql = """
        INSERT INTO weather_hourly
            (city, observed_at, temperature_c, precipitation_mm, wind_speed_kmh)
        VALUES %s
        ON CONFLICT (city, observed_at) DO UPDATE SET
            temperature_c    = EXCLUDED.temperature_c,
            precipitation_mm = EXCLUDED.precipitation_mm,
            wind_speed_kmh   = EXCLUDED.wind_speed_kmh,
            loaded_at        = now()
    """
    with connection.cursor() as cursor:
        execute_values(cursor, sql, rows)
    return len(rows)


def get_connection():
    load_dotenv()
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def main():
    connection = get_connection()
    try:
        with connection:  # commits if everything succeeds, rolls back on error
            for city, (lat, lon) in CITIES.items():
                raw = with_retries(extract, lat, lon)
                df = transform(raw, city)
                loaded = load(df, connection)
                log.info("%s: extracted %d, loaded %d rows", city, len(raw["hourly"]["time"]), loaded)
    finally:
        connection.close()


if __name__ == "__main__":
    main()

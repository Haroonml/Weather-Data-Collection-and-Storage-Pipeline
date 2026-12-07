
import requests
import pandas as pd
import json
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

india = ZoneInfo("Asia/Kolkata")

station_id = "42099"
location = "Ludhiana, Punjab"
latitude = 30.8667
longitude = 75.9333

url = "https://api.open-meteo.com/v1/forecast"

tomorrow = (datetime.now(india).date() + timedelta(days=1)).isoformat()

for folder in ["data/raw", "data/processed", "logs"]:
    Path(folder).mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    force=True
)

logger = logging.getLogger(__name__)


def extract_data():

    print("\nExtracting weather data...")

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "daily": "temperature_2m_max",
        "timezone": "Asia/Kolkata",
        "start_date": tomorrow,
        "end_date": tomorrow
    }

    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()

        if data.get("error"):
            raise ValueError(data.get("reason", "API error"))

        if "daily" not in data:
            raise ValueError("Daily forecast data missing")

        dates = data["daily"].get("time")
        temps = data["daily"].get("temperature_2m_max")

        if not dates or not temps:
            raise ValueError("Empty forecast data")

        if len(dates) != len(temps):
            raise ValueError("Date and temperature count mismatch")

        with open(f"data/raw/weather_{tomorrow}.json", "w") as file:
            json.dump(data, file, indent=4)

        logger.info("Data extracted successfully")
        print("Extraction successful!")

        return data

    except requests.exceptions.Timeout:
        logger.error("API request timed out")
        print("API request timed out!")

    except requests.exceptions.ConnectionError:
        logger.error("Connection failed")
        print("Internet connection failed!")

    except (requests.exceptions.RequestException,
            ValueError, json.JSONDecodeError, OSError) as e:
        logger.error(f"Extraction error: {e}")
        print("Extraction error:", e)

    return None


def transform_data(data):

    print("\nCleaning and transforming data...")

    try:
        dates = data["daily"]["time"]
        temps = data["daily"]["temperature_2m_max"]

        df = pd.DataFrame({
            "station_id": [station_id] * len(dates),
            "location": [location] * len(dates),
            "collected_at": datetime.now(india).isoformat(
                timespec="seconds"
            ),
            "target_date": dates,
            "forecast_high_c": temps
        })

        df["target_date"] = pd.to_datetime(
            df["target_date"], errors="coerce"
        )

        df["forecast_high_c"] = pd.to_numeric(
            df["forecast_high_c"], errors="coerce"
        ).round(2)

        df["location"] = df["location"].str.strip().str.title()
        df["station_id"] = df["station_id"].astype(str).str.strip()

        df.drop_duplicates(inplace=True)

        df.dropna(
            subset=["station_id", "target_date", "forecast_high_c"],
            inplace=True
        )

        df = df[df["forecast_high_c"].between(-60, 60)]

        if df.empty:
            raise ValueError("No valid records after cleaning")

        df["year"] = df["target_date"].dt.year
        df["month"] = df["target_date"].dt.month

        df.reset_index(drop=True, inplace=True)

        print("Cleaning and transformation successful!")
        logger.info("Data cleaned and transformed successfully")

        return df

    except (KeyError, ValueError, TypeError) as e:
        logger.error(f"Transformation error: {e}")
        print("Transformation error:", e)
        return None


def validate_data(df):

    print("\nValidating data...")

    try:
        if df is None or df.empty:
            raise ValueError("Dataset is empty")

        if df.isnull().any().any():
            raise ValueError("Missing values detected")

        if not df["forecast_high_c"].between(-60, 60).all():
            raise ValueError("Invalid temperature values")

        if df.duplicated(
            subset=["station_id", "target_date"]
        ).any():
            raise ValueError("Duplicate records found")

        if not (df["target_date"].dt.date > datetime.now(india).date()).all():
            raise ValueError("Invalid forecast date")

        if not (df["target_date"].dt.date.astype(str) == tomorrow).all():
            raise ValueError("Unexpected forecast date")

        print("Validation successful!")
        logger.info("Data validation successful")

        return True

    except (ValueError, KeyError, TypeError) as e:
        print("Validation failed:", e)
        logger.error(f"Validation error: {e}")
        return False


def load_data(df):

    print("\nLoading data...")

    filename = "data/processed/weather_history.csv"

    try:
        if Path(filename).exists():
            old_data = pd.read_csv(filename)

            if not old_data.empty:
                old_data["target_date"] = pd.to_datetime(
                    old_data["target_date"], errors="coerce"
                )

                df = pd.concat([old_data, df], ignore_index=True)

        df["target_date"] = pd.to_datetime(
            df["target_date"], errors="coerce"
        )

        df.drop_duplicates(
            subset=["station_id", "target_date"],
            keep="last",
            inplace=True
        )

        df.sort_values(by="target_date", inplace=True)
        df.reset_index(drop=True, inplace=True)

        df.to_csv(filename, index=False)

        print("Data saved successfully!")
        logger.info("Data loaded successfully")

        return df

    except (OSError, ValueError, KeyError,
            pd.errors.ParserError, pd.errors.EmptyDataError) as e:
        print("Loading error:", e)
        logger.error(f"Loading error: {e}")
        return None


def run_pipeline():

    start = datetime.now(india)

    print("\n========== WEATHER ETL PIPELINE ==========")

    try:
        data = extract_data()
        if data is None:
            return

        df = transform_data(data)
        if df is None:
            return

        if not validate_data(df):
            return

        final_data = load_data(df)
        if final_data is None:
            return

        duration = (datetime.now(india) - start).total_seconds()

        print("\n========== PIPELINE SUMMARY ==========")
        print("Location       :", location)
        print("Station ID     :", station_id)
        print("Forecast Date  :", tomorrow)
        print("Records Saved  :", len(final_data))
        print("Execution Time :", round(duration, 2), "seconds")

        print("\nFinal Dataset:\n")
        print(final_data.to_string(index=False))

        print("\nPIPELINE COMPLETED SUCCESSFULLY!")
        logger.info("Pipeline completed successfully")

    except Exception as e:
        print("Unexpected pipeline error:", e)
        logger.exception("Pipeline failed")


if __name__ == "__main__":
    run_pipeline()

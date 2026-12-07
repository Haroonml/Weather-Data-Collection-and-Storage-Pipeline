# Weather-Data-Collection-and-Storage-Pipeline

This Python project collects tomorrow’s predicted maximum temperature for Ludhiana, Punjab. Each run saves the raw Open-Meteo response as JSON, cleans the forecast with pandas, and updates a local CSV history. Run it on successive days to build a record of the daily forecasts.

Run the project

Use Python 3.9 or later and an internet connection. From the folder containing DataCA3.py, run these commands:

python -m pip install requests pandas tzdata
python DataCA3.py

On Windows, you can use py in place of python in both commands. The script creates its output folders in the current working directory, so run it from the same folder each time.

How the pipeline works

Stage

Function

What it does

Extract

extract_data()

Requests the daily maximum temperature for tomorrow in the Asia/Kolkata timezone. Checks that the date and temperature lists are present and equal in length, then saves the JSON response.

Transform

transform_data()

Parses dates and temperatures, rounds temperatures to two decimal places, cleans location labels, removes duplicate rows and drops missing or out-of-range readings. Derives year and month from the forecast date.

Validate

validate_data()

Checks that the cleaned batch contains data, has no missing fields, and has one row per station and target date. Every date must match tomorrow and every temperature must be between −60°C and 60°C, inclusive.

Load

load_data()

Combines the cleaned batch with the existing CSV, keeps the last row for each station and target date, sorts the history by date, and writes it to disk.

The forecast request uses coordinates 30.8667, 75.9333. The script labels the result with station ID 42099. The temperature is a prediction for those coordinates. Open-Meteo Forecast API

Output files

Path

Contents

data/raw/weather_YYYY-MM-DD.json

API response for the target date shown in the filename. A new extraction for that date overwrites the file.

data/processed/weather_history.csv

Forecast history across runs.

logs/pipeline.log

Timestamped messages about completed stages and errors.

In the CSV, collected_at tells you when the script processed the forecast in Indian local time. target_date tells you which day the prediction covers. The remaining columns are station_id, location, forecast_high_c, year, and month.

Check a run

Open the CSV and look for tomorrow’s date and a value in forecast_high_c. The terminal also prints the dataset and execution time. Records Saved counts all rows in the resulting history, including earlier dates.

Rerun caveat: The script intends to keep the latest forecast for each station and date. When pandas reads an existing CSV, it can infer the numeric-looking station ID as an integer. New rows use a string ID, so a same-day rerun can leave a duplicate. To make this check reliable, read the history in load_data() with pd.read_csv(filename, dtype={"station_id": str}).

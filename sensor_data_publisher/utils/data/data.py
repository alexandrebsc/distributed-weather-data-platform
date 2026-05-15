"""File reserved to functions used to get the data as object table."""

import csv
import logging
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from types import MappingProxyType

import pandas as pd
from utils.data.open_meteo_client import OpenMeteoClient
from utils.data.tables_dataclasses import City, CityRow

log = logging.getLogger(__name__)


def get_cities_table(file: Path | str) -> Mapping[int, CityRow]:
    """Return hash table mapping int → CityRow."""
    table: dict[int, CityRow] = {}

    with Path(file).open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            city_row = CityRow.from_dict(row)
            table[city_row.id] = city_row

    return MappingProxyType(table)


def download_hourly_weather_data(
    cities: list[City],
    dest_folder: str,
    start_date: datetime,
    end_date: datetime,
    *,
    exist_skip: bool = False,
) -> Path:
    """Download hourly weather data for cities listed. Return metadata csv."""
    cities_csv = Path(f"{dest_folder}/cities.csv")
    enumerated_cities = list(enumerate(cities, start=1))

    if exist_skip and _should_skip_download(enumerated_cities, cities_csv):
        log.debug("Download skipped. Data already available.")
        return cities_csv

    global_cities_weather_path = f"{dest_folder}/global_cities_weather"
    Path(global_cities_weather_path).mkdir(exist_ok=True, parents=True)

    client = OpenMeteoClient()

    cities_metadata: list[CityRow] = []
    for idx, city in enumerated_cities:
        df, enhanced_city = client.get_df_and_enhanced_city(
            {
                "latitude": city.lat,
                "longitude": city.lon,
                "start_date": start_date.strftime("%Y-%m-%d"),
                "end_date": end_date.strftime("%Y-%m-%d"),
                "hourly": [
                    "temperature_2m",
                    "relative_humidity_2m",
                    "precipitation",
                    "rain",
                    "cloud_cover",
                    "cloud_cover_low",
                    "cloud_cover_mid",
                    "cloud_cover_high",
                ],
            },
            city,
        )

        file = f"{global_cities_weather_path}/{idx}.csv"

        df.to_csv(
            file,
            encoding="utf-8",
            index=False,
        )

        cities_metadata.append(CityRow(idx, enhanced_city, file))

    df = pd.DataFrame([row.to_dict() for row in cities_metadata])
    df.to_csv(cities_csv, encoding="utf-8", index=False)

    return cities_csv


def _should_skip_download(
    enumerated_cities: list[(int, City)],
    cities_csv_path: str,
) -> bool:
    """Return True if download can be safely skipped.

    Conditions:
    - csv's exists
    - Cities id and name matches

    Note: doesn't validate start and end date.
    """
    if not cities_csv_path.exists():
        return False

    df = pd.read_csv(cities_csv_path)

    if len(df) != len(enumerated_cities):
        return False

    for idx, city in enumerated_cities:
        rows = df.loc[(df["id"] == idx) & (df["name"] == city.name)]

        if len(rows) != 1 or not Path(df.iloc[0]["file"]).exists():
            return False

    return True

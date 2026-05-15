"""Module OpenMeteoClient."""

import logging

import openmeteo_requests
import pandas as pd
import requests_cache
from openmeteo_requests.Client import WeatherApiResponse
from retry_requests import retry
from utils.data.tables_dataclasses import City


class OpenMeteoClient:
    """Client for getting data weather from Open-Meteo."""

    _url = "https://archive-api.open-meteo.com/v1/archive"

    def __init__(self) -> None:
        """Initialize a OpenMeteoClient."""
        cache_session = requests_cache.CachedSession(".cache", expire_after=-1)
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        self._openmeteo = openmeteo_requests.Client(session=retry_session)
        self._log = logging.getLogger(__name__)

    def get_df_and_enhanced_city(
        self,
        params: dict,
        city: City,
    ) -> tuple[pd.DataFrame, City]:
        """Return weather data dataframe and enhanced city object."""
        response = self._openmeteo.weather_api(self._url, params=params)[0]

        city_enhanced_with_sensor_metadata = City(
            name=city.name,
            country=city.country,
            lat=response.Latitude(),
            lon=response.Longitude(),
            elevation=response.Elevation(),
        )

        return (
            self._get_df_from_response(response, params),
            city_enhanced_with_sensor_metadata,
        )

    def _get_df_from_response(
        self,
        response: WeatherApiResponse,
        params: dict,
    ) -> pd.DataFrame:
        hourly = response.Hourly()

        hourly_data = {
            "date": pd.date_range(
                start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
                end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
                freq=pd.Timedelta(seconds=hourly.Interval()),
                inclusive="left",
            ),
        }

        for idx, data in enumerate(params["hourly"]):
            hourly_data[data] = hourly.Variables(idx).ValuesAsNumpy()

        return pd.DataFrame(data=hourly_data)

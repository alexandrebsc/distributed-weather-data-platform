"""Script that generates sensor data base on real historical data."""  # noqa: INP001

# ruff: noqa: D103

import logging
import os
import random
from datetime import UTC, datetime

from utils.constants import global_cities
from utils.data.data import download_hourly_weather_data, get_cities_table
from utils.simulation_runner import (
    PubSubConfig,
    SensorConfig,
    SimulationConfig,
    SimulationRunner,
)

TIME_MULTIPLIER = float(os.getenv("TIME_MULTIPLIER", "1.0"))
MAX_SIMULATED_ELAPSED = float(os.getenv("MAX_SIMULATED_ELAPSED", "900"))
EVENT_FREQUENCY = float(os.getenv("EVENT_FREQUENCY", "30.0"))
QUANTITY_OF_SENSORS = int(os.getenv("QUANTITY_OF_SENSORS", "2000"))

START_DATE = datetime.fromisoformat(os.getenv("START_DATE", "2025-01-01")).astimezone(
    UTC,
)
END_DATE = datetime.fromisoformat(os.getenv("END_DATE", "2025-02-01")).astimezone(UTC)

schema_env = os.getenv("SCHEMA_SWITCH_TIME")
if schema_env is None:
    SCHEMA_SWITCH_TIME = START_DATE + (END_DATE - START_DATE) / 2
else:
    SCHEMA_SWITCH_TIME = datetime.fromisoformat(schema_env).astimezone(UTC)

TARGET_LOOP_SECONDS = float(os.getenv("LOOP_INTERVAL", "0.5"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")


log = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.getLevelNamesMapping()[LOG_LEVEL])

    cities_csv = download_hourly_weather_data(
        global_cities,
        dest_folder="/data",
        start_date=START_DATE,
        end_date=END_DATE,
        exist_skip=True,
    )

    random.seed(1)

    SimulationRunner(
        pubsub_config=PubSubConfig(
            project_id=os.environ["PUBSUB_PROJECT_ID"],
            topic_id=os.environ["TOPIC_ID"],
        ),
        sensor_config=SensorConfig(
            cities_table=get_cities_table(cities_csv),
            event_frequency=EVENT_FREQUENCY,
            quantity_of_sensors=QUANTITY_OF_SENSORS,
        ),
        simulation_config=SimulationConfig(
            start_date=START_DATE,
            time_multiplier=TIME_MULTIPLIER,
            schema_switch_time=SCHEMA_SWITCH_TIME,
            target_loop_seconds=TARGET_LOOP_SECONDS,
            max_simulated_elapsed=MAX_SIMULATED_ELAPSED,
        ),
    ).run()


if __name__ == "__main__":
    main()

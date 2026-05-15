"""Module SimulationRunner."""

import logging
import math
import time
from collections.abc import Mapping
from concurrent import futures
from dataclasses import dataclass
from datetime import datetime, timedelta

import orjson
from google.cloud import pubsub_v1

from utils.data.tables_dataclasses import CityRow
from utils.data.weather_table import WeatherTable
from utils.sensor import EmulatedSensor, OutOfAvailableDataRangeError, SchemaVersion

log = logging.getLogger(__name__)


@dataclass
class PubSubConfig:
    """Configuration related to Pub/Sub publishing."""

    project_id: str
    topic_id: str


@dataclass
class SensorConfig:
    """Configuration for sensor behavior.

    Attributes:
        cities_table:
            Table containing rows of city data and metadata for weather file.
            That will be used by the sensors as a reference to generate mocked data.

        quantity_of_sensors:
            Total number of emulated sensors. Sensors are evenly distributed
            across all cities.

        event_frequency:
            Frequency (in simulated seconds) at which each sensor emits events.

            Examples:
                1.0   -> 1 event per simulated second per sensor
                60.0  -> 1 event per simulated minute per sensor

            This directly controls the base event rate per sensor.

    """  # noqa: D214

    cities_table: Mapping[int, CityRow]
    quantity_of_sensors: int
    event_frequency: float


@dataclass
class SimulationConfig:
    """Configuration controlling simulation time and execution.

    Attributes:
        start_date:
            Initial simulated timestamp.

        time_multiplier:
            Controls how fast simulated time progresses relative to real time.

            Examples:
                10.0  -> 1 real second = 10 simulated seconds
                0.5   -> slower-than-real-time simulation

            Note:
                Maximum effective speed depends on CPU and Pub/Sub throughput.

        schema_switch_time:
            Simulated timestamp at which all sensors switch schema version.

        target_loop_seconds:
            Target duration of each loop iteration in real time.
            Used to stabilize CPU usage and batching behavior.

        max_simulated_elapsed:
            Caps time_multiplier to prevent large jumps in simulated time.

    """  # noqa: D214

    start_date: datetime
    time_multiplier: float
    schema_switch_time: datetime
    target_loop_seconds: float
    max_simulated_elapsed: float


class SimulationRunner:
    """Runs a time-driven simulation that emits sensor events to Pub/Sub.

    Responsibilities:

    - Advance simulated time independently from real time
    - Coordinate multiple sensors generating events
    - Publish events to Pub/Sub
    - Apply schema evolution at a configured timestamp
    - Control loop pacing to balance throughput and resource usage

    Throughput estimation:

        events/sec ≈ (quantity_of_sensors / event_frequency) * time_multiplier

    Example:
        2000 sensors, 1s frequency, 10x multiplier → ~20k events/sec

    """

    def __init__(
        self,
        pubsub_config: PubSubConfig,
        simulation_config: SimulationConfig,
        sensor_config: SensorConfig,
    ) -> None:
        """Initialize the simulation runner."""
        self.simulation_config = simulation_config
        self.sensors = self._create_sensors(sensor_config)

        self.publisher = pubsub_v1.PublisherClient()
        self.topic_path = self.publisher.topic_path(
            pubsub_config.project_id,
            pubsub_config.topic_id,
        )

        self.current_time = simulation_config.start_date
        self.log_time = self.current_time

        self.schema_switched = False
        self.last_real_time = time.time()

        log.info(
            "Simulation ready | sensors=%s freq=%ss multiplier=%sx",
            sensor_config.quantity_of_sensors,
            sensor_config.event_frequency,
            simulation_config.time_multiplier,
        )

    def _create_sensors(self, sensor_config: SensorConfig) -> list[EmulatedSensor]:
        """Create sensors evenly distributed across cities."""
        log.info("Creating %s sensors...", sensor_config.quantity_of_sensors)

        quantity_per_city = math.ceil(
            sensor_config.quantity_of_sensors / len(sensor_config.cities_table),
        )

        weather_tables = {
            city.file: WeatherTable(city.file)
            for city in sensor_config.cities_table.values()
        }

        return [
            EmulatedSensor(
                weather_tables[city_row.file],
                city_row,
                event_frequency=sensor_config.event_frequency,
            )
            for city_row in sensor_config.cities_table.values()
            for _ in range(quantity_per_city)
        ][: sensor_config.quantity_of_sensors]

    def run(self) -> None:
        """Execute the simulation loop.

        Each iteration:

        1. Publishes sensor events
        2. Applies schema changes if needed
        3. Advances simulated time
        4. Sleeps to maintain loop pacing

        Stops when all sensors exhaust available historical data.
        """
        while True:
            loop_start = time.time()
            log.info("Publishing data for %s", self.current_time)

            try:
                self._publish()
            except OutOfAvailableDataRangeError:
                log.info("All data generated until %s", self.current_time)
                break

            self._switch_schema_if_needed()
            self._advance_time()
            self._pace_loop(loop_start)

    def _publish(self) -> None:
        """Publish all queued sensor events for the current simulated time."""
        futures_to_wait = [
            self.publisher.publish(
                self.topic_path,
                orjson.dumps(data),
                unix_timestamp=(
                    str(data["unix_timestamp"]) if "unix_timestamp" in data else ""
                ),
                iso_timestamp=(data.get("iso_timestamp") or ""),
            )
            for sensor in self.sensors
            for data in sensor.get_queued_events_payload(self.current_time)
        ]

        futures.wait(futures_to_wait, return_when=futures.ALL_COMPLETED)

    def _switch_schema_if_needed(self) -> None:
        """Switch all sensors to V2 schema when threshold is reached."""
        if (
            not self.schema_switched
            and self.current_time >= self.simulation_config.schema_switch_time
        ):
            log.info("Switching sensors to SchemaVersion.V2 at %s", self.current_time)
            for sensor in self.sensors:
                sensor.schema = SchemaVersion.V2
            self.schema_switched = True

    def _advance_time(self) -> None:
        """Advance simulated time based on real elapsed time."""
        now = time.time()
        real_elapsed = now - self.last_real_time
        self.last_real_time = now

        simulated_elapsed = real_elapsed * self.simulation_config.time_multiplier

        max_elapsed = self.simulation_config.max_simulated_elapsed
        if simulated_elapsed > max_elapsed:
            log.debug(
                "Capping simulated elapsed time from %.2fs to %.2fs",
                simulated_elapsed,
                max_elapsed,
            )
            simulated_elapsed = max_elapsed

        next_time = self.current_time + timedelta(seconds=simulated_elapsed)

        if (
            not self.schema_switched
            and next_time > self.simulation_config.schema_switch_time
        ):
            self.current_time = self.simulation_config.schema_switch_time
        else:
            self.current_time = next_time

    def _pace_loop(self, loop_start: float) -> None:
        """Sleep to maintain a stable loop interval."""
        elapsed = time.time() - loop_start
        sleep_time = max(0, self.simulation_config.target_loop_seconds - elapsed)
        time.sleep(sleep_time)

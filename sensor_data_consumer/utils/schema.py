"""PubSub message expected schema for parquet."""

from datetime import UTC, datetime

import pyarrow as pa


def get_datetime_from_attributes(attributes: dict) -> datetime:
    """Return the datetime for any schema event."""
    # Schema v1
    if attributes.get("iso_timestamp") is not None:
        return datetime.fromisoformat(attributes["iso_timestamp"])

    # Schema v2
    return datetime.fromtimestamp(int(attributes["unix_timestamp"]), tz=UTC)


schema = pa.schema(
    [
        # Common
        pa.field("sensor_id", pa.string()),
        pa.field("publish_timestamp", pa.string(), nullable=True),
        # Schema v1
        pa.field("city_name", pa.string(), nullable=True),
        pa.field("iso_timestamp", pa.string(), nullable=True),
        # Schema v2
        pa.field("city_id", pa.int32(), nullable=True),
        pa.field("unix_timestamp", pa.int64(), nullable=True),
        # Weather
        pa.field("temperature_2m", pa.float64()),
        pa.field("relative_humidity_2m", pa.float64()),
        pa.field("precipitation", pa.float64()),
        pa.field("rain", pa.float64()),
        pa.field("cloud_cover", pa.float64()),
        pa.field("cloud_cover_low", pa.float64()),
        pa.field("cloud_cover_mid", pa.float64()),
        pa.field("cloud_cover_high", pa.float64()),
    ],
)

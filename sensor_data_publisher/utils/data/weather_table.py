"""Module WeatherTable."""

import csv
from bisect import bisect_left
from datetime import datetime
from pathlib import Path
from types import MappingProxyType

from utils.data.tables_dataclasses import Weather


class WeatherTable:
    """Table for Weather obejects indexed by datetime."""

    def __init__(self, file: Path | str, index_col: str = "date") -> None:
        """Initialize hash table mapping datetime → Weather."""
        table: dict[datetime, Weather] = {}

        with Path(file).open(newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                index = datetime.fromisoformat(row[index_col])

                table[index] = Weather.from_dict(row)

        self._table = MappingProxyType(table)
        self._sorted_keys = sorted(self._table.keys())
        self._min_time = self._sorted_keys[0]
        self._max_time = self._sorted_keys[-1]

    @property
    def min_time(self) -> datetime:
        """Return the first (therefore 'min') date in the table."""
        return self._min_time

    @property
    def max_time(self) -> datetime:
        """Return the last (therefore 'max') date in the table."""
        return self._max_time

    def get_last_known_data(self, time: datetime) -> Weather:
        """Return the most recent Weather observation at or before ``time``.

        This performs a lookup for the greatest reference timestamp that is
        less than or equal to ``time`` and returns the corresponding Weather
        entry.
        """
        return self._table[self._get_reference_time(time)]

    def _get_reference_time(self, time: datetime) -> datetime:
        idx = bisect_left(self._sorted_keys, time)

        if idx == 0:
            if time == self.min_time:
                return self._sorted_keys[0]

            msg = f"No data for {time} available. Min time is: {self.min_time}."
            raise ValueError(msg)

        return self._sorted_keys[idx - 1]

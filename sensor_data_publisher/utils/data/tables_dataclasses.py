"""Dataclasses for data entities."""

from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Weather:
    """Weather data."""

    temperature_2m: float
    relative_humidity_2m: float
    precipitation: float
    rain: float
    cloud_cover: float
    cloud_cover_low: float
    cloud_cover_mid: float
    cloud_cover_high: float

    @classmethod
    def from_dict(cls, row: dict[str, float | str]) -> "City":
        """Return a Weather from a flat dict."""
        return cls(
            temperature_2m=float(row["temperature_2m"]),
            relative_humidity_2m=float(row["relative_humidity_2m"]),
            precipitation=float(row["precipitation"]),
            rain=float(row["rain"]),
            cloud_cover=float(row["cloud_cover"]),
            cloud_cover_low=float(row["cloud_cover_low"]),
            cloud_cover_mid=float(row["cloud_cover_mid"]),
            cloud_cover_high=float(row["cloud_cover_high"]),
        )


@dataclass(frozen=True)
class City:
    """City data."""

    name: str | None
    country: str | None
    lat: float
    lon: float
    elevation: float | None = None

    def __str__(self) -> str:  # noqa: D105
        if self.name and self.country:
            header = f"{self.name}, {self.country} | "
        elif self.name:
            header = f"{self.name} | "
        elif self.country:
            header = f"{self.country} | "
        else:
            header = ""

        elevation = f"{self.elevation} m asl | " if self.elevation else ""

        return (
            f"{header}"
            f"{elevation}"
            f"{abs(self.lat):.3f}° {'N' if self.lat >= 0 else 'S'}, "
            f"{abs(self.lon):.3f}° {'E' if self.lon >= 0 else 'W'}"
        )

    @classmethod
    def from_dict(cls, row: dict[str, str]) -> "City":
        """Return a City from a flat dict."""
        return cls(
            name=row.get("name"),
            country=row.get("country"),
            lat=float(row["lat"]),
            lon=float(row["lon"]),
            elevation=float(row["elevation"]) if row.get("elevation") else None,
        )


@dataclass(frozen=True)
class CityRow:
    """City data and metadata for weather file and id."""

    id: int
    city: City
    file: str

    def to_dict(self) -> dict:
        """Return a flat dict with all data."""
        base = asdict(self.city)
        base.update({"id": self.id, "file": self.file})
        return base

    @classmethod
    def from_dict(cls, row: dict[str, str]) -> "CityRow":
        """Return a CityRow from a flat dict."""
        return cls(
            id=int(row["id"]),
            city=City.from_dict(row),
            file=row["file"],
        )

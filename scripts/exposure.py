"""The data model's quake exposure rule, shared by the drill generator and the tests.

docs/data-model.md: a quake exposes a facility when distance_km < 10 ** (0.5 * magnitude - 1.55); HIGH inside half
that radius, LOW otherwise. A SENSOR hazard exposes its one facility at LOW. Computed here
exactly as written, because the Flink SQL implements the same formula.
"""

import math

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def exposure_radius_km(magnitude: float) -> float:
    return 10 ** (0.5 * magnitude - 1.55)


def quake_exposure(distance_km: float, magnitude: float) -> str:
    radius = exposure_radius_km(magnitude)
    if distance_km >= radius:
        return "NONE"
    return "HIGH" if distance_km < radius / 2 else "LOW"


def sensor_exposure() -> str:
    """A sensor anomaly alone is LOW: Elevated for any facility, a card only for criticality 1 (sql/32)."""
    return "LOW"


def offset(lat: float, lon: float, distance_km: float, bearing_deg: float) -> tuple[float, float]:
    """The point `distance_km` away from (lat, lon) on a compass bearing (flat-earth, fine under 30 km)."""
    b = math.radians(bearing_deg)
    dlat = distance_km * math.cos(b) / 111.195
    dlon = distance_km * math.sin(b) / (111.195 * math.cos(math.radians(lat)))
    return lat + dlat, lon + dlon

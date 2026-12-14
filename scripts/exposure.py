"""The data model's quake exposure rule, shared by the drill generator and the tests.

docs/data-model.md: a quake exposes a facility when distance_km < 10 ** (0.5 * magnitude - 1.55); HIGH inside half
that radius, LOW otherwise, except that a LOW inside the radius becomes HIGH when the facility has a live SENSOR
hazard in SENSOR_WINDOW_MIN of the quake. A SENSOR hazard alone exposes its one facility at LOW. Computed here
exactly as written, because the Flink SQL implements the same formula.
"""

import math

EARTH_RADIUS_KM = 6371.0088
# Minutes before and after a quake's occurred_at within which a sensor hazard on the same facility raises it (sql/31).
SENSOR_WINDOW_MIN = (1, 5)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def exposure_radius_km(magnitude: float) -> float:
    return 10 ** (0.5 * magnitude - 1.55)


def quake_exposure(distance_km: float, magnitude: float, sensor_live: bool = False) -> str:
    """The raise applies after the radius test, so a sensor never exposes a facility the quake does not reach."""
    radius = exposure_radius_km(magnitude)
    if distance_km >= radius:
        return "NONE"
    return "HIGH" if distance_km < radius / 2 or sensor_live else "LOW"


def sensor_exposure() -> str:
    """A sensor anomaly alone is LOW: Elevated for any facility, a card only for criticality 1 (sql/32)."""
    return "LOW"


def offset(lat: float, lon: float, distance_km: float, bearing_deg: float) -> tuple[float, float]:
    """The point `distance_km` away from (lat, lon) on a compass bearing (flat-earth, fine under 30 km)."""
    b = math.radians(bearing_deg)
    dlat = distance_km * math.cos(b) / 111.195
    dlon = distance_km * math.sin(b) / (111.195 * math.cos(math.radians(lat)))
    return lat + dlat, lon + dlon

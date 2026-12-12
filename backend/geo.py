"""Geospatial and H3 hexagonal grid helpers for Navi Mumbai."""

from __future__ import annotations

import math
from typing import Tuple

import h3

from backend.config import H3_RESOLUTION

EARTH_RADIUS_KM = 6371.0

# Approximate demo coverage for Navi Mumbai store and customer points.
NAVI_MUMBAI_BOUNDS = {
    "min_lat": 18.950,
    "max_lat": 19.175,
    "min_lon": 72.965,
    "max_lon": 73.130,
}

# Approximate neighborhood anchors keep generated customers on the city side of
# the coast and near the stores; these are simulated demo coordinates.
NAVI_MUMBAI_HOTSPOTS = (
    (19.0770, 72.9980),  # Vashi
    (19.0627, 73.0092),  # Sanpada
    (19.0362, 73.0224),  # Nerul
    (19.0177, 73.0395),  # Belapur
    (19.0471, 73.0694),  # Kharghar
    (19.0142, 73.0817),  # Kamothe
    (19.0362, 73.0994),  # Kalamboli
    (18.9894, 73.1173),  # Panvel
    (19.1025, 73.0101),  # Koparkhairane
    (19.1174, 72.9992),  # Ghansoli
    (19.1562, 72.9978),  # Airoli
)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return great-circle distance in kilometers between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def latlon_to_h3(lat: float, lon: float, res: int = H3_RESOLUTION) -> str:
    """Convert lat/lon to an H3 cell ID (compatible with h3 v3 and v4 APIs)."""
    if hasattr(h3, "latlng_to_cell"):
        return h3.latlng_to_cell(lat, lon, res)
    return h3.geo_to_h3(lat, lon, res)


def h3_cell_center(cell_id: str) -> Tuple[float, float]:
    """Return the H3 grid-space center as (latitude, longitude) degrees."""
    if hasattr(h3, "cell_to_latlng"):
        return tuple(h3.cell_to_latlng(cell_id))
    return tuple(h3.h3_to_geo(cell_id))

def h3_to_boundary(cell_id: str) -> list[Tuple[float, float]]:
    """Return polygon vertices [(lat, lon), ...] for an H3 cell."""
    if hasattr(h3, "cell_to_boundary"):
        return list(h3.cell_to_boundary(cell_id))
    return list(h3.h3_to_geo_boundary(cell_id))


def h3_neighbors(cell_id: str, k: int = 1) -> list[str]:
    """Return H3 k-ring neighbor cell IDs."""
    if hasattr(h3, "grid_disk"):
        return list(h3.grid_disk(cell_id, k))
    return list(h3.k_ring(cell_id, k))



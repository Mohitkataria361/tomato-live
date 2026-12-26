import math

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two WGS84 coordinates in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def estimate_eta_seconds(
    from_lat: float,
    from_lng: float,
    to_lat: float,
    to_lng: float,
    avg_speed_kmh: float = 25.0,
    buffer_seconds: int = 0,
) -> tuple[int, int]:
    """Return (eta_seconds, distance_meters) using Haversine distance and city speed."""
    distance_km = haversine_km(from_lat, from_lng, to_lat, to_lng)
    distance_meters = int(round(distance_km * 1000.0))
    speed_mps = max(avg_speed_kmh * (1000.0 / 3600.0), 1.0)
    travel_seconds = distance_meters / speed_mps
    eta_seconds = max(0, int(round(travel_seconds + buffer_seconds)))
    return eta_seconds, distance_meters

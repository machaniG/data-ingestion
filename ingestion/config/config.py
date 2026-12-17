# Target cities, coordinates, Autobahn IDs
"""
Keep all coordinates, highway IDs, and checkpoint zones in ingestion/config.py so adding a second city later 
(like Amsterdam or Paris) requires zero code changes.
"""

LOCATIONS = [
    {"zone_id": "berlin_center", "lat": 52.5200, "lon": 13.4050},
    {"zone_id": "berlin_south_a10", "lat": 52.3015, "lon": 13.2608},
]

AUTOBAHN_ROADS = ["A10", "A100", "A113", "A115"]

TRAFFIC_CHECKPOINTS = [
    {"checkpoint_id": "mitte_alex", "district": "Mitte", "lat": 52.5219, "lon": 13.4132},
    {"checkpoint_id": "kreuzberg_kotti", "district": "Friedrichshain-Kreuzberg", "lat": 52.4990, "lon": 13.4180},
    {"checkpoint_id": "neukoelln_hermannplatz", "district": "Neukölln", "lat": 52.4872, "lon": 13.4247},
    {"checkpoint_id": "charlottenburg_zoo", "district": "Charlottenburg-Wilmersdorf", "lat": 52.5075, "lon": 13.3326},
    {"checkpoint_id": "prenzlauer_berg", "district": "Pankow", "lat": 52.5388, "lon": 13.4244},
    {"checkpoint_id": "a100_tempelhof", "district": "Tempelhof-Schöneberg", "lat": 52.4665, "lon": 13.3858},
]

AIRBNB_SNAPSHOTS = [
    {"city_path": "germany/be/berlin", "snapshot_date": "2026-09-19"},
]
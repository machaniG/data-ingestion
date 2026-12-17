# Shared requests.Session with retries & timeouts
"""
A reusable session helper so every API call across the project automatically retries on transient 429 or 5xx errors with exponential backoff:
"""

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingestion.governance import load_ingestion_policy


def get_retry_session(
    total_retries: int | None = None,
    backoff_factor: float = 0.5,
) -> requests.Session:
    """Returns a requests.Session configured with automatic retries and backoff."""
    if total_retries is None:
        max_attempts = load_ingestion_policy()["retries"]["max_attempts"]
        total_retries = max_attempts - 1

    session = requests.Session()
    retry_strategy = Retry(
        total=total_retries,
        connect=total_retries,
        read=total_retries,
        status=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

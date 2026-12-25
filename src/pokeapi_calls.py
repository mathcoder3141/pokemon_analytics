import requests
import logging
from urllib.parse import urlsplit, urlunsplit

logger = logging.getLogger(__name__)

def normalize_url(url):
    """
    Normalizes API URLs by removing trailing slashes from the path.
    Preserves query parameters and fragments.
    """
    parsed = urlsplit(url)

    normalized_path = parsed.path.rstrip('/')

    return urlunsplit(
        parsed._replace(path=normalized_path)
    )

session = requests.Session()

def get_index(endpoint):
    """
    Gets data fraom an endpoint endpoint of PokeAPI and returns
    a list containing all available records.
    Handles API pagination through the `next` response key.
    """

    url = f'https://pokeapi.co/api/v2/{endpoint}'
    all_records = []

    while url:
        response = session.get(url, timeout = 30)
        response.raise_for_status()
        data = response.json()
        all_records.extend(data["results"])
        url = data["next"]
    return all_records

def get_record(url, required_keys=None):
    """
    Retrieves an individual record from PokeAPI.

    Normalizes URLs, validates HTTP responses, and optionally
    validates the returned JSON payload.
    """

    request_url = normalize_url(url)

    response = session.get(request_url, timeout = 30)
    response.raise_for_status()

    record = response.json()

    if not isinstance(record, dict):
        logger.warning(
            "Expected JSON object from %s, Recieved %s",
            request_url,
            type(record).__name__
        )

        return None

    if required_keys:
        missing_keys = set(required_keys) - record.keys()

        if missing_keys:
            logger.warning(
                "Missing expected fields from %s: %s",
                request_url,
                sorted(missing_keys)
            )

            return None

    return record

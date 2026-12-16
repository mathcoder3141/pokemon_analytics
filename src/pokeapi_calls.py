import requests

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

def get_record(url):
    """
    Gets a single resource from a PokeAPI URL and returns
    the full JSON response.
    """
    response = session.get(url, timeout = 30)
    if response.status_code == 404:
        print(f"WARNING: 404 for {url}, skipping")
    response.raise_for_status()

    return response.json()

import json
import os

from airflow.sdk import dag, task, task_group
from datetime import datetime, timedelta, timezone
from airflow.providers.http.sensors.http import HttpSensor
from pokeapi_calls import get_index, get_record, normalize_url
from make_database import make_database, make_tables

PROJECT_DIR = os.environ.get("POKEMON_PROJECT_DIR", "/opt/airflow/pokemon_analytics")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", PROJECT_DIR)
DBT_BIN = os.environ.get("DBT_BIN", "/opt/airflow/dbt_venv/bin/dbt")
EXTRACT_DATA_DIR = os.path.join(PROJECT_DIR, "data", "extract")
# dbt runs from its own project directory and reads profiles.yml from there.
DBT_ENV = {"DBT_PROFILES_DIR": DBT_PROJECT_DIR}
os.makedirs(EXTRACT_DATA_DIR, exist_ok=True)

default_args = {
    "owner" : "Randall Hall",
    "retries" : 2,
    "retry_delay" : timedelta(minutes=1)
}

@dag(
    dag_id = "pokemon_elt",
    description = "Weekly ELT workflow: extracts from PokeAPI, loads raw JSON into DuckDB, and transforms with dbt.",
    schedule = "@weekly",
    start_date = datetime(2026, 11, 18),
    max_active_runs = 1, # Set because of DuckDB's file lock.
    catchup = False,
    default_args = default_args,
    tags=["airflow3", "pokemon", "elt"]
)

def pokemon_pipeline():
    """
    Weekly ELT pipeline: PokeAPI to DuckDB to dbt.
    
    1) Checks the API first to see if it's up.
    2a) Gets all of the Pokemon from the PokeAPI's Pokemon endpoint.
    2b) Gets all of the pokemon types from the PokeAPI's Types endpoint.
    2c) Gets all of the Pokemon's moves from the PokeAPI's Moves endpoint.
    2d) Creates the raw tables for the Pokemon, their types, and their moves.
    2e) Loads the raw data into their respective tables.
    3) Cleans the dbt workspace.
    4) Installs dbt packages.
    5) Transforms the models.
    6) Generates the dbt project docs.
    """

    check_api = HttpSensor(
        task_id="check_api",
        http_conn_id="pokeapi",
        endpoint="api/v2/pokemon?limit=1",
        poke_interval=60,
        timeout=60 * 30,
        mode="reschedule",
        retries=2,
        retry_delay=timedelta(minutes=2),
    )

    @task
    def make_database_and_tables():
        conn = make_database()
        make_tables(conn)
        conn.close()

    @task_group(group_id = 'extract_and_prepare')
    def extract_and_prepare():

        @task
        def extract_raw_pokemon():
        
            pokemon_index = get_index("pokemon")
            total = len(pokemon_index)

            pokemon_path = os.path.join(
                EXTRACT_DATA_DIR,
                "pokemon_index.jsonl"
            )

            with open(pokemon_path, "w") as pokemon_file:
                for index, pokemon in enumerate(pokemon_index, start=1):
                    print(f"Extracting {index}/{total}: {pokemon['name']}")
                    
                    pokemon_response = get_record(
                        url = pokemon["url"],
                        required_keys=['id', 'name']
                    )

                    if pokemon_response is None:
                        continue

                    pokemon_id = pokemon_response['id']
                    pokemon_name = pokemon_response['name']
                    source_url = pokemon["url"]
        
                    pokemon_data = {
                        "id": pokemon_id,
                        "name": pokemon_name,
                        "raw_json": pokemon_response,
                        "source_url": normalize_url(source_url)
                    }

                    pokemon_file.write(json.dumps(pokemon_data) + "\n")
            
            return pokemon_path

        @task
        def extract_raw_pokemon_species(pokemon_path):
            
            total = sum(1 for _ in open(pokemon_path, "r"))

            species_path = os.path.join(
                EXTRACT_DATA_DIR,
                "pokemon_species_index.jsonl"
            )

            with (
                open(species_path, "w") as species_file,
                open(pokemon_path, "r") as pokemon_file
            ):
                    for index, species in enumerate(pokemon_file, start=1):
                        pokemon_data = json.loads(species)
                        
                        print(f"Extracting {index}/{total}: {pokemon_data['name']}")
                        
                        species_url = pokemon_data["raw_json"]["species"]["url"]
                        species_response = get_record(
                            url = species_url,
                            required_keys=['id', 'name']
                        )

                        if species_response is None:
                            continue
                        
                        pokemon_id = pokemon_data["id"]
                        species_id = species_response['id']
                        source_url = species_url
            
                        species_data = {
                            "species_id": species_id,
                            "pokemon_id": pokemon_id,
                            "raw_json": species_response,
                            "source_url": normalize_url(source_url)
                        }

                        species_file.write(json.dumps(species_data) + "\n")
            
            return species_path

        @task
        def extract_raw_types():
            type_index = get_index('type')
            total = len(type_index)

            type_path = os.path.join(
                EXTRACT_DATA_DIR,
                'type_index.jsonl'
            )

            with open(type_path, 'w') as type_file:
                for index, type in enumerate(type_index, start=1):
                    print(f"Extracting {index} / {total}: {type['name']}")
                    type_url = type['url']
                    type_details = get_record(
                        url = type_url,
                        required_keys=['id', 'name']
                    )

                    if type_details is None:
                        continue

                    type_id = type_details['id']
                    type_name = type_details['name']


                    type_data = {
                        "id" : type_id,
                        "name" : type_name,
                        "raw_json": type_details,
                        "source_url": normalize_url(type_url)
                    }

                    type_file.write(json.dumps(type_data) + "\n")

            return type_path

        @task
        def extract_raw_moves():
            move_index = get_index('move')
            total = len(move_index)

            move_path = os.path.join(
                EXTRACT_DATA_DIR,
                'move_index.jsonl'
            )

            with open(move_path, 'w') as move_file:
                for index, move in enumerate(move_index, start=1):
                    print(f"Extracting {index} / {total}: {move['name']}")
                    move_url = move['url']
                    move_details = get_record(
                        url = move_url,
                        required_keys=['id', 'name']
                    )

                    if move_details is None:
                        continue

                    move_id = move_details['id']
                    move_name = move_details['name']


                    move_data = {
                        "id" : move_id,
                        "name" : move_name,
                        "raw_json": move_details,
                        "source_url": normalize_url(move_url)
                    }

                    move_file.write(json.dumps(move_data) + "\n")

            return move_path
        
        @task
        def prepare_raw_pokemon_types(pokemon_path):
            types_path = os.path.join(
                EXTRACT_DATA_DIR,
                "pokemon_types.jsonl"
            )

            with (
                open(types_path, "w") as pokemon_types_file,
                open(pokemon_path, "r") as pokemon_file
            ):
                for pokemon in pokemon_file:
                    pokemon_data = json.loads(pokemon)
                    
                    for type_info in pokemon_data["raw_json"]["types"]:
                        type_url = type_info["type"]["url"]
                        type_id = type_url.rstrip("/").split("/")[-1]
                        types_data = {
                            "pokemon_id": pokemon_data["id"],
                            "type_id": type_id,
                            "raw_json": type_info
                        }

                        pokemon_types_file.write(json.dumps(types_data) + "\n")

            return types_path

        @task
        def prepare_raw_pokemon_moves(pokemon_path):
            moves_path = os.path.join(
                EXTRACT_DATA_DIR,
                "pokemon_moves.jsonl"
            )
            with (
                open(moves_path, "w") as pokemon_moves_file,
                open(pokemon_path, "r") as pokemon_file
            ):
                for pokemon in pokemon_file:
                    pokemon_data = json.loads(pokemon)
                    
                    for move_info in pokemon_data["raw_json"]["moves"]:
                        move_url = move_info["move"]["url"]
                        move_id = move_url.rstrip("/").split("/")[-1]
                        moves_data = {
                            "pokemon_id": pokemon_data["id"],
                            "move_id": move_id,
                            "raw_json": move_info
                        }

                        pokemon_moves_file.write(json.dumps(moves_data) + "\n")

            return moves_path
        
        @task
        def prepare_raw_pokemon_stats(pokemon_path):
            stats_path = os.path.join(
                EXTRACT_DATA_DIR,
                "pokemon_stats.jsonl"
            )

            with (
                open(stats_path, "w") as pokemon_stats_file,
                open(pokemon_path, "r") as pokemon_file
            ):
                for pokemon in pokemon_file:
                    pokemon_data = json.loads(pokemon)
                    
                    for stat in pokemon_data["raw_json"]["stats"]:
                        stat_url = stat["stat"]["url"]
                        stat_id = stat_url.rstrip("/").split("/")[-1]
                        stats_data = {
                            "pokemon_id": pokemon_data["id"],
                            "stat_id": stat_id,
                            "raw_json": stat
                        }

                        pokemon_stats_file.write(json.dumps(stats_data) + "\n")
                    
            
            return stats_path

        @task
        def prepare_raw_pokemon_abilities(pokemon_path):
            abilities_path = os.path.join(
                EXTRACT_DATA_DIR,
                "pokemon_abilities.jsonl"
            )
            with (
                open(abilities_path, "w") as pokemon_abilities_file,
                open(pokemon_path, "r") as pokemon_file
            ):
                for pokemon in pokemon_file:
                    pokemon_data = json.loads(pokemon)
                    
                    for ability in pokemon_data["raw_json"]["abilities"]:
                        ability_url = ability["ability"]["url"]
                        ability_id = ability_url.rstrip("/").split("/")[-1]
                        abilities_data = {
                            "pokemon_id": pokemon_data["id"],
                            "ability_id": ability_id,
                            "raw_json": ability
                        }

                        pokemon_abilities_file.write(json.dumps(abilities_data) + "\n")

            return abilities_path


        pokemon_extract = extract_raw_pokemon()
        species_extract = extract_raw_pokemon_species(pokemon_path=pokemon_extract)
        type_extract = extract_raw_types()
        move_extract = extract_raw_moves()
        
        stats_prepare = prepare_raw_pokemon_stats(pokemon_path=pokemon_extract)
        abilities_prepare = prepare_raw_pokemon_abilities(pokemon_path=pokemon_extract)
        moves_prepare = prepare_raw_pokemon_moves(pokemon_path=pokemon_extract)
        types_prepare = prepare_raw_pokemon_types(pokemon_path=pokemon_extract)

        database_setup >> [pokemon_extract, type_extract, move_extract]

        return {
            "pokemon": pokemon_extract,
            "species": species_extract,
            "types": type_extract,
            "moves": move_extract,
            "pokemon_types": types_prepare,
            "pokemon_moves": moves_prepare,
            "pokemon_stats": stats_prepare,
            "pokemon_abilities": abilities_prepare,
        }

        
    @task_group(group_id = 'load_duckdb')
    def load_ddb():
        @task
        def load_raw_pokemon(pokemon_path):
            conn = make_database()
            try:
                conn.execute(
                    """
                    INSERT INTO raw_pokemon (
                        id,
                        name,
                        raw_json,
                        loaded_at,
                        source_url
                    )
                    SELECT
                        id,
                        name,
                        raw_json,
                        current_timestamp,
                        source_url
                    FROM read_json(?, format = 'newline_delimited')
                    ON CONFLICT (id) DO UPDATE SET
                        name = excluded.name,
                        raw_json = excluded.raw_json,
                        loaded_at = excluded.loaded_at,
                        source_url = excluded.source_url;
                    """,
                    (pokemon_path,)
                )
            finally:
                conn.close()

        @task
        def load_raw_pokemon_species(species_path):
            conn = make_database()
            try:
                conn.execute(
                    """
                    INSERT INTO raw_pokemon_species (
                        species_id,
                        pokemon_id,
                        raw_json,
                        loaded_at,
                        source_url
                    )
                    SELECT
                        species_id,
                        pokemon_id,
                        raw_json,
                        current_timestamp,
                        source_url
                    FROM read_json(?, format = 'newline_delimited')
                    ON CONFLICT (species_id, pokemon_id) DO UPDATE SET
                        raw_json = excluded.raw_json,
                        loaded_at = excluded.loaded_at,
                        source_url = excluded.source_url;
                    """,
                    (species_path,)
                )
            finally:
                conn.close()

        @task
        def load_raw_pokemon_types(types_path):
            loaded_at = datetime.now(timezone.utc)
            conn = make_database()
            try:
                with open(types_path, "r") as types_file:
                    for type_record in types_file:
                        type_data = json.loads(type_record)
                        conn.execute(
                            """
                            INSERT INTO raw_pokemon_types (pokemon_id, type_id, raw_json, loaded_at)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT (pokemon_id, type_id) DO UPDATE SET
                                raw_json = excluded.raw_json,
                                loaded_at = excluded.loaded_at;
                            """,
                            (
                                type_data["pokemon_id"],
                                type_data["type_id"],
                                json.dumps(type_data["raw_json"]),
                                loaded_at,
                            )
                        )
            finally:
                conn.close()

        @task
        def load_raw_pokemon_moves(moves_path):
            conn = make_database()
            try:
                conn.execute(
                    """
                    INSERT INTO raw_pokemon_moves (
                        pokemon_id,
                        move_id,
                        raw_json,
                        loaded_at
                    )
                    SELECT
                        pokemon_id,
                        move_id,
                        raw_json,
                        current_timestamp
                    FROM read_json(?, format = 'newline_delimited')
                    ON CONFLICT (pokemon_id, move_id) DO UPDATE SET
                        raw_json = excluded.raw_json,
                        loaded_at = excluded.loaded_at;
                    """,
                    (moves_path,)
                )
            finally:
                conn.close()

        @task
        def load_raw_pokemon_abilities(abilities_path):
            loaded_at = datetime.now(timezone.utc)
            conn = make_database()
            try:
                with open(abilities_path, "r") as abilities_file:
                    for ability_record in abilities_file:
                        ability_data = json.loads(ability_record)
                        conn.execute(
                            """
                            INSERT INTO raw_pokemon_abilities (pokemon_id, ability_id, raw_json, loaded_at)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT (pokemon_id, ability_id) DO UPDATE SET
                                raw_json = excluded.raw_json,
                                loaded_at = excluded.loaded_at;
                            """,
                            (
                                ability_data["pokemon_id"],
                                ability_data["ability_id"],
                                json.dumps(ability_data["raw_json"]),
                                loaded_at
                            )
                        )
            finally:
                conn.close()

        @task
        def load_raw_moves(move_path):
            loaded_at = datetime.now(timezone.utc)
            conn = make_database()
            try:
                with open(move_path, "r") as move_file:
                    for move in move_file:
                        move_data = json.loads(move)
                        conn.execute(
                        """
                            INSERT INTO raw_moves (id, name, raw_json, loaded_at, source_url)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(id) DO UPDATE SET
                                name = excluded.name,
                                raw_json = excluded.raw_json,
                                loaded_at = excluded.loaded_at,
                                source_url = excluded.source_url;
                        """,
                        (
                            move_data["id"],
                            move_data["name"],
                            json.dumps(move_data["raw_json"]),
                            loaded_at,
                            move_data["source_url"]
                        )
                    )
            finally:
                conn.close()

        @task
        def load_raw_types(type_path):
            loaded_at = datetime.now(timezone.utc)
            conn = make_database()
            try:
                with open(type_path, "r") as type_file:
                    for typ in type_file:
                        typ_data = json.loads(typ)
                        conn.execute(
                        """
                            INSERT INTO raw_types (id, name, raw_json, loaded_at, source_url)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(id) DO UPDATE SET
                                name = excluded.name,
                                raw_json = excluded.raw_json,
                                loaded_at = excluded.loaded_at,
                                source_url = excluded.source_url;
                        """,
                        (
                            typ_data["id"],
                            typ_data["name"],
                            json.dumps(typ_data["raw_json"]),
                            loaded_at,
                            typ_data["source_url"]
                        )
                    )
            finally:
                conn.close()

        @task
        def load_raw_pokemon_stats(stats_path):
            loaded_at = datetime.now(timezone.utc)
            conn = make_database()
            try:
                with open(stats_path, "r") as stats_file:
                    for stat_record in stats_file:
                        stat_data = json.loads(stat_record)
                        conn.execute(
                            """
                            INSERT INTO raw_pokemon_stats (pokemon_id, stat_id, raw_json, loaded_at)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT (pokemon_id, stat_id) DO UPDATE SET
                                raw_json = excluded.raw_json,
                                loaded_at = excluded.loaded_at;
                            """,
                            (
                                stat_data["pokemon_id"],
                                stat_data["stat_id"],
                                json.dumps(stat_data["raw_json"]),
                                loaded_at
                            )
                        )
            finally:
                conn.close()

        load_pokemon = load_raw_pokemon(pokemon_path=extract_and_prep['pokemon'])
        load_pokemon_species = load_raw_pokemon_species(species_path=extract_and_prep['species'])
        load_pokemon_types = load_raw_pokemon_types(types_path=extract_and_prep['pokemon_types'])
        load_pokemon_moves = load_raw_pokemon_moves(moves_path=extract_and_prep['pokemon_moves'])
        load_pokemon_abilities = load_raw_pokemon_abilities(abilities_path=extract_and_prep['pokemon_abilities'])
        load_pokemon_stats = load_raw_pokemon_stats(stats_path=extract_and_prep['pokemon_stats'])
        load_types = load_raw_types(type_path=extract_and_prep['types'])
        load_moves = load_raw_moves(move_path=extract_and_prep['moves'])

        (
            load_pokemon >> 
            load_pokemon_species >>
            load_pokemon_types >>
            load_pokemon_moves >>
            load_pokemon_abilities >>
            load_moves >>
            load_types >>
            load_pokemon_stats
        )

    @task.bash(
        task_id = "dbt_deps",
        cwd = DBT_PROJECT_DIR,
        env = DBT_ENV,
        append_env = True,
        retries = 0
    )
    def dbt_deps():
        return f"{DBT_BIN} deps"

    @task_group(group_id = 'transform_and_validate_duckdb')
    def transform_duckdb():

        @task.bash(
            task_id = "dbt_run_incoming",
            cwd = DBT_PROJECT_DIR,
            env = DBT_ENV,
            append_env = True,
            retries = 0
        )
        def dbt_run_incoming():
            return f"{DBT_BIN} run -s 1_incoming"

        @task.bash(
            task_id = "dbt_run_staging",
            cwd = DBT_PROJECT_DIR,
            env = DBT_ENV,
            append_env = True,
            retries = 0
        )
        def dbt_run_staging():
            return f"{DBT_BIN} run -s 2_staging"

        @task.bash(
            task_id = "dbt_run_intermediate",
            cwd = DBT_PROJECT_DIR,
            env = DBT_ENV,
            append_env = True,
            retries = 0
        )
        def dbt_run_intermediate():
            return f"{DBT_BIN} run -s 3_intermediate"

        @task.bash(
            task_id = "dbt_run_marts",
            cwd = DBT_PROJECT_DIR,
            env = DBT_ENV,
            append_env = True,
            retries = 0
        )
        def dbt_run_marts():
            return f"{DBT_BIN} run -s 4_marts"

        @task.bash(
            task_id = "dbt_test",
            cwd = DBT_PROJECT_DIR,
            env = DBT_ENV,
            append_env = True,
            retries = 0
        )
        def dbt_test():
            return f"{DBT_BIN} test"

        dbt_deps_task = dbt_deps()
        dbt_run_incoming_task = dbt_run_incoming()
        dbt_run_staging_task = dbt_run_staging()
        dbt_run_intermediate_task = dbt_run_intermediate()
        dbt_run_marts_task = dbt_run_marts()
        dbt_test_task = dbt_test()

        dbt_deps_task >> dbt_run_incoming_task
        dbt_run_incoming_task >> dbt_run_staging_task
        dbt_run_staging_task >> dbt_run_intermediate_task
        dbt_run_intermediate_task >> dbt_run_marts_task
        dbt_run_marts_task >> dbt_test_task

    @task.bash(
        task_id = "dbt_docs",
        cwd = DBT_PROJECT_DIR,
        env = DBT_ENV,
        append_env = True,
        retries = 0
    )
    def dbt_docs():
        return f"{DBT_BIN} docs generate"


    database_setup = make_database_and_tables()
    extract_and_prep = extract_and_prepare()
    load_duckdb = load_ddb()
    dbt_transform = transform_duckdb()
    dbt_docs_task = dbt_docs()


    
    check_api >> database_setup
    
    load_duckdb >> dbt_transform
    
    dbt_transform >> dbt_docs_task
    
pokemon_pipeline()

from sqlalchemy import create_engine
from sqlalchemy_utils import database_exists, create_database
import os

POKEMON_DB_PATH = os.environ.get("POKEMON_DB_PATH")

def make_database():
    """
    Creates a DuckDB database if it does not already exist.
    """

    engine = create_engine(f"duckdb:///{POKEMON_DB_PATH}")

    return engine.connect()

def make_tables(conn):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_pokemon (
            id INTEGER PRIMARY KEY,
            name VARCHAR,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            source_url VARCHAR
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_pokemon_moves (
            pokemon_id INTEGER,
            move_id INTEGER,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            PRIMARY KEY (pokemon_id, move_id)
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_pokemon_abilities (
            pokemon_id INTEGER,
            ability_id INTEGER,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            PRIMARY KEY (pokemon_id, ability_id)
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_pokemon_stats (
            pokemon_id INTEGER,
            stat_id INTEGER,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            PRIMARY KEY (pokemon_id, stat_id)
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_pokemon_types (
            pokemon_id INTEGER,
            type_id INTEGER,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            PRIMARY KEY (pokemon_id, type_id)
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_pokemon_species (
            pokemon_id INTEGER,
            species_id INTEGER,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            source_url VARCHAR,
            PRIMARY KEY (pokemon_id, species_id)
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_types (
            id INTEGER PRIMARY KEY,
            name VARCHAR,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            source_url VARCHAR
        );
        """
    )

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_moves (
            id INTEGER PRIMARY KEY,
            name VARCHAR,
            raw_json JSON,
            loaded_at TIMESTAMPTZ,
            source_url VARCHAR
        );
        """
    )

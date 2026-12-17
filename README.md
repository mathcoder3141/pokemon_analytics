# Pokémon Analytics Pipeline

A personal analytics engineering project: a weekly Airflow pipeline that extracts the full [PokeAPI](https://pokeapi.co) dataset, preserves every raw JSON payload in DuckDB, and models it with dbt into a tested, documented dimensional layer.

The project is built to show how semi-structured API data becomes analytics-ready tables:

- **Raw payloads are preserved.** Nothing is discarded at ingestion.
- **Nested arrays are split into child-grain records** (types, moves, stats, abilities) keyed to their parent Pokémon, then normalized in dbt.
- **Loads are idempotent.** Re-running the DAG upserts on primary keys and never duplicates rows.
- **Models are layered and tested** (incoming, staging, intermediate, marts), with dimensions and bridge tables for many-to-many relationships.

## Architecture

```
PokéAPI
   │  paginated index + detail endpoints (Python, requests)
   ▼
JSONL extract files (data/extract/)
   │  nested arrays split into child-grain records
   ▼
DuckDB raw tables (raw_*)     ← idempotent upserts, full payload + loaded_at
   │
   ▼
dbt: 1_incoming → 2_staging → 3_intermediate → 4_marts
   │
   ▼
dbt tests + generated docs
```

## Repository layout

| Path | Purpose |
| ---- | ------- |
| `dags/pokemon.py` | The Airflow DAG (`pokemon_elt`): task definitions and dependencies |
| `src/pokeapi_calls.py` | HTTP helpers: `get_index` (handles pagination via `next`) and `get_record` (single-resource fetch) |
| `src/make_database.py` | DuckDB connection helper and DDL for the raw tables |
| `models/` | dbt models, organized by layer |
| `Dockerfile`, `docker-compose.yaml` | Local Airflow environment |
| `.sqlfluff` | SQL style rules |

## The DAG

**DAG ID:** `pokemon_elt` | **Schedule:** weekly | **Retries:** 2 (1-minute delay) | **Max active runs:** 1

`max_active_runs` is capped at 1 because DuckDB allows only one process to hold the database file at a time. For the same reason, the raw loads run one after another rather than in parallel.

| Stage | Tasks |
| ----- | ----- |
| Pre-flight | `check_api`: an HTTP sensor (reschedule mode, 60-second poke, 30-minute timeout) that waits for PokeAPI to respond |
| Setup | `make_database_and_tables`: creates the raw tables if they don't exist |
| Extract | `extract_raw_pokemon`, `extract_raw_pokemon_species`, `extract_raw_types`, `extract_raw_moves`: fetch every record and write JSONL files |
| Prepare | `prepare_raw_pokemon_types`, `_moves`, `_stats`, `_abilities`: split the nested arrays in each Pokémon payload into child-grain records keyed by `pokemon_id` and the entity ID |
| Load | `load_raw_*`: upsert each JSONL file into its raw table (serialized) |
| Transform | `dbt_deps` → `dbt_run_incoming` → `dbt_run_staging` → `dbt_run_intermediate` → `dbt_run_marts` → `dbt_test` → `dbt_docs` |

Extract and prepare tasks pass JSONL file paths between tasks, so they need a shared filesystem. That works in the single-node Docker setup used here.

## Handling semi-structured data

PokeAPI responses are nested JSON: a single Pokémon payload contains arrays of types, moves, stats and abilities, each with its own nested objects.

1. **Land the raw payload.** The full response for each Pokémon, species, type and move is stored in a `raw_json` column, together with `loaded_at` and `source_url`.
2. **Split nested arrays into child-grain records.** Python turns each array element into its own record keyed by `(pokemon_id, entity_id)` and loads it into a dedicated raw table. That gives dbt a stable grain to build on.
3. **Normalize in dbt.** Staging models standardize the raw JSON into relational models, and intermediate models unpack deeper nested relationships.

Because the full payload is always retained, models can be rebuilt or extended without calling the API again.

### Idempotency

Every raw load is an `INSERT ... ON CONFLICT DO UPDATE` on the table's primary key, so a re-run updates existing rows instead of duplicating them. Table creation uses `CREATE TABLE IF NOT EXISTS`, and extract files are overwritten on each run.

## Setup

### Prerequisites

- Python 3.9
- Git
- Docker
- Optional: the [DuckDB CLI](https://duckdb.org/docs/installation/) for exploring the database

### Configuration

The DAG reads these environment variables:

| Variable | Purpose | Default |
| -------- | ------- | ------- |
| `POKEMON_DB_PATH` | Path to the DuckDB file | none (required) |
| `POKEMON_PROJECT_DIR` | Project root inside the Airflow container | `/opt/airflow/pokemon_analytics` |
| `DBT_PROJECT_DIR` | Location of `dbt_project.yml` and `profiles.yml` | same as project root |
| `DBT_BIN` | Path to the dbt executable | `/opt/airflow/dbt_venv/bin/dbt` |

### Run the pipeline with Airflow (Docker)

```
git clone https://github.com/mathcoder3141/pokemon_analytics.git
cd pokemon_analytics

docker compose up airflow-init
docker compose up -d
# UI at localhost:8080, trigger the pokemon_elt DAG
```

### Run dbt on its own

If the raw tables are already loaded, you can run dbt directly:

```
python -m venv .venv
source .venv/bin/activate
pip install -r dbt-requirements.txt

dbt deps
dbt build
```

`dbt build` runs each model followed by its tests, in dependency order. dbt connects to the DuckDB file configured in `profiles.yml`.

Each layer lands in its own DuckDB schema:

| Layer | Schema |
| ----- | ------ |
| 1_incoming | `incoming` |
| 2_staging | `staging` |
| 3_intermediate | `intermediate` |
| 4_marts | `marts` |

### Troubleshooting

**`Could not set lock on file ... pokemon.duckdb`**: DuckDB allows only one process to hold the database file at a time. Close any open DuckDB CLI session, notebook or SQL client before running the DAG or dbt.

## Data model

Models are organized into four layers:

| Layer | Purpose | Examples |
| ----- | ------- | -------- |
| 1_incoming | Retain ingested API data and source payloads | incoming_pokemon, incoming_moves, incoming_types |
| 2_staging | Standardize source data into relational models | stg_pokemon, stg_pokemon_moves, stg_pokemon_species |
| 3_intermediate | Apply reusable transformations and unpack nested relationships | int_pokemon_moves, int_type_damage_relations |
| 4_marts | Expose analytical dimensions and relationship models | dim_pokemon, dim_moves, dim_pokemon_stats, dim_type_effectiveness, bridge_pokemon_moves |

The marts distinguish entities from relationships. For example, `dim_moves` describes moves, while `bridge_pokemon_moves` represents the moves a Pokémon can learn.

`dim_type_effectiveness` describes the type matchup multiplier between an attacking move type and a defending Pokémon type. It represents type effectiveness, not the complete damage calculation for an individual move.

## Data quality and documentation

Model and column descriptions document the dbt project, and data tests validate it:

- Unique and non-null checks on key columns
- Composite uniqueness checks on relationship tables
- Relationship checks between related models
- Accepted-value checks on categorical attributes

The intended grain of each model determines which uniqueness tests apply. For example, a Pokémon-to-move relationship has a different grain and purpose from the move dimension.

## Example analyses

The marts answer questions like these directly. All queries count each species once, using its base form (the lowest `pokemon_id`), because `dim_pokemon` also contains alternate forms such as Mega evolutions and cosmetic variants.

### 1. Which Pokémon type has the highest average base stats?

```
with base_forms as (
    select species_id, min(pokemon_id) as pokemon_id
    from marts.dim_pokemon
    group by species_id
),
pokemon_by_type as (
    select pokemon_id, primary_type_name as type_name
    from marts.dim_pokemon_types
    union all
    select pokemon_id, secondary_type_name
    from marts.dim_pokemon_types
    where secondary_type_name is not null
)
select
    t.type_name,
    count(*) as species_count,
    round(avg(s.base_stat_total), 1) as avg_base_stat_total
from base_forms as b
inner join pokemon_by_type as t
    on b.pokemon_id = t.pokemon_id
inner join marts.dim_pokemon_stats as s
    on b.pokemon_id = s.pokemon_id
group by t.type_name
order by avg_base_stat_total desc
limit 5;
```

| type_name | species_count | avg_base_stat_total |
| --------- | ------------- | ------------------- |
| dragon    | 70            | 504.8               |
| steel     | 65            | 479.7               |
| fighting  | 73            | 467.1               |
| dark      | 69            | 459.6               |
| psychic   | 102           | 457.5               |

Dual-type species count toward both of their types.

### 2. How have Pokémon changed across generations?

```
with base_forms as (
    select species_id, min(pokemon_id) as pokemon_id
    from marts.dim_pokemon
    group by species_id
)
select
    sp.generation_name,
    count(*) as species_count,
    round(avg(s.base_stat_total), 1) as avg_base_stat_total,
    round(avg(s.attack), 1) as avg_attack,
    round(avg(s.speed), 1) as avg_speed
from base_forms as b
inner join marts.dim_pokemon_species as sp
    on b.species_id = sp.species_id
inner join marts.dim_pokemon_stats as s
    on b.pokemon_id = s.pokemon_id
group by sp.generation_name
order by min(b.species_id);
```

| generation_name | species_count | avg_base_stat_total | avg_attack | avg_speed |
| --------------- | ------------- | ------------------- | ---------- | --------- |
| generation-i    | 151           | 407.6               | 72.9       | 69.1      |
| generation-ii   | 100           | 407.2               | 68.3       | 61.4      |
| generation-iii  | 135           | 403.7               | 73.1       | 61.6      |
| generation-iv   | 107           | 445.6               | 80.2       | 69.5      |
| generation-v    | 156           | 425.8               | 81.0       | 66.6      |
| generation-vi   | 72            | 429.3               | 72.5       | 65.7      |
| generation-vii  | 88            | 449.4               | 84.8       | 65.4      |
| generation-viii | 96            | 439.2               | 82.9       | 68.9      |
| generation-ix   | 120           | 457.4               | 82.4       | 75.5      |

Average base stats were flat through the first three generations and have trended upward since, with Generation IX highest at 457.4.

### 3. Which type combinations are the rarest?

```
with base_forms as (
    select species_id, min(pokemon_id) as pokemon_id
    from marts.dim_pokemon
    group by species_id
),
all_combos as (
    select a.type_name || '/' || b.type_name as combo
    from (select distinct primary_type_name as type_name from marts.dim_pokemon_types) as a
    inner join (select distinct primary_type_name as type_name from marts.dim_pokemon_types) as b
      on a.type_name < b.type_name
),
observed as (
    select
        least(primary_type_name, secondary_type_name) || '/' ||
        greatest(primary_type_name, secondary_type_name) as combo,
        count(*) as species_count
    from base_forms
    inner join marts.dim_pokemon_types using (pokemon_id)
    where secondary_type_name is not null
    group by 1
)
select c.combo, coalesce(o.species_count, 0) as species_count
from all_combos as c
left join observed as o
    on c.combo = o.combo
order by species_count, c.combo
limit 5;
```

| combo          | species_count |
| -------------- | ------------- |
| bug/dragon     | 0             |
| bug/normal     | 0             |
| dragon/fairy   | 0             |
| electric/fire  | 0             |
| electric/grass | 0             |

Of the 153 possible dual-type combinations, 17 have no species at all. Combinations are treated as unordered, so Fire/Flying and Flying/Fire are the same.

## Technology stack

| Component | Technology |
| --------- | ---------- |
| Language | Python |
| Source | PokeAPI |
| Warehouse | DuckDB |
| Transformation | dbt Core |
| Orchestration | Apache Airflow 3 |
| Containerization | Docker, Docker Compose |
| Linting | SQLFluff |
| Version control and CI | Git, GitHub, GitHub Actions |

## Design decisions and known limitations

- **Full refresh, not incremental.** Every run re-fetches the entire API with sequential requests. That is fine at this size. At larger scale it would need incremental extraction with watermarks, parallel workers, and object storage in place of local files.
- **Upserts do not remove deleted records.** Raw tables are updated in place, so a record removed from the API would remain in the warehouse until the tables are rebuilt.
- **Single-writer warehouse.** DuckDB's file lock is why loads are serialized and why only one DAG run can be active at a time.
- **No dashboard layer yet.** The example analyses above run directly against the marts.

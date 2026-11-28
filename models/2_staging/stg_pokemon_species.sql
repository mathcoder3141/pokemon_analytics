with

src as (

    select
        pokemon_id,
        species_id,
        species_json
    from {{ ref('incoming_pokemon_species') }}

),

pokemon_species as (

    select
        pokemon_id,
        species_id,

        cast(
            json_extract(
                species_json,
                '$.base_happiness'
            ) as integer
        ) as base_happiness,

        cast(
            json_extract(
                species_json,
                '$.capture_rate'
            ) as integer
        ) as capture_rate,

        cast(
            json_extract(
                species_json,
                '$.has_gender_differences'
            ) as boolean
        ) as has_gender_differences,

        cast(
            json_extract(
                species_json,
                '$.hatch_counter'
            ) as integer
        ) as hatch_counter,

        cast(
            json_extract(
                species_json,
                '$.is_baby'
            ) as boolean
        ) as is_baby,

        cast(
            json_extract(
                species_json,
                '$.is_mythical'
            ) as boolean
        ) as is_mythical,

        cast(
            json_extract(
                species_json,
                '$.is_legendary'
            ) as boolean
        ) as is_legendary,

        json_extract_string(
            species_json,
            '$.growth_rate.name'
        ) as growth_rate_name,

        json_extract_string(
            species_json,
            '$.habitat.name'
        ) as habitat_name,

        json_extract_string(
            species_json,
            '$.generation.name'
        ) as generation_name,

        json_extract_string(
            species_json,
            '$.name'
        ) as species_name
    from src
)

select * from pokemon_species

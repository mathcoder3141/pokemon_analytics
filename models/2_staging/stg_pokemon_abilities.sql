with

src as (

    select
        pokemon_id,
        ability_id,
        raw_json
    from {{ ref('incoming_pokemon_abilities') }}

),

abilities as (

    select
        pokemon_id,
        ability_id,

        json_extract_string(
            raw_json,
            '$.ability.name'
        ) as ability_name,

        json_extract_string(
            raw_json,
            '$.ability.url'
        ) as ability_url,

        cast(
            json_extract(
                raw_json,
                '$.is_hidden'
            ) as boolean
        ) as is_hidden,

        cast(
            json_extract(
                raw_json,
                '$.slot'
            ) as integer
        ) as slot
    from src
)

select * from abilities

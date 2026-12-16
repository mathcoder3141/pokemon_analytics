with

src as (

    select
        pokemon_id,
        stat_id,
        raw_json
    from {{ ref('incoming_pokemon_stats') }}

),

final as (

    select
        pokemon_id,
        stat_id,

        cast(
            json_extract(
                raw_json,
                '$.base_stat'
            ) as integer
        ) as base_stat,

        cast(
            json_extract(
                raw_json,
                '$.effort'
            ) as integer
        ) as effort,

        json_extract_string(
            raw_json,
            '$.stat.name'
        ) as stat_name,

        json_extract_string(
            raw_json,
            '$.stat.url'
        ) as stat_url
    from src

)

select * from final

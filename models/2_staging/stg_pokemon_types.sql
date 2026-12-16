with

src as (

    select
        pokemon_id,
        type_id,
        raw_json
    from {{ ref('incoming_pokemon_types') }}

),

final as (

    select
        pokemon_id,
        type_id,

        cast(
            json_extract(
                raw_json,
                '$.slot'
            ) as integer
        ) as slot,

        json_extract_string(
            raw_json,
            '$.type.name'
        ) as type_name,

        json_extract_string(
            raw_json,
            '$.type.url'
        ) as type_url
    from src

)

select * from final

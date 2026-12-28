{{ config(
  materialized='table',
  tags=["marcomms", "staging"]
) }}

-- Instagram posts, one row per feed post or reel on every connected business account.
-- the media stream returns the account's full history on every sync (Aug 2015 onward for
-- @bhumiorg), so a plain table is enough here, unlike the account and insights streams.
-- posted_date is the IST calendar date, which is what the team means by "posted on".
-- content_format folds media_type and media_product_type into the labels the team uses:
-- REELS -> Reel, CAROUSEL_ALBUM -> Carousel, VIDEO on the feed -> Video, IMAGE -> Image.
-- like_count / comments_count come from the media object and, unlike the insights stream,
-- are populated for carousels too.

with source as (
    select
        nullif(btrim(id::text), '') as media_id,
        nullif(btrim(business_account_id::text), '') as business_account_id,
        nullif(btrim(username::text), '') as username,
        timestamp as posted_at,
        (timestamp at time zone 'Asia/Kolkata')::date as posted_date,
        nullif(btrim(media_type::text), '') as media_type,
        nullif(btrim(media_product_type::text), '') as media_product_type,
        caption,
        nullif(btrim(permalink::text), '') as permalink,
        nullif(btrim(shortcode::text), '') as shortcode,
        like_count::bigint as like_count,
        comments_count::bigint as comments_count,
        is_comment_enabled,
        _airbyte_extracted_at as extracted_at
    from {{ source('marcomms_instagram', 'media') }}
),

deduped as (
    select
        *,
        row_number() over (partition by media_id order by extracted_at desc) as row_rank
    from source
    where media_id is not null
)

select
    media_id,
    business_account_id,
    username,
    posted_at,
    posted_date,
    media_type,
    media_product_type,
    case
        when media_product_type = 'REELS' then 'Reel'
        when media_product_type = 'STORY' then 'Story'
        when media_type = 'CAROUSEL_ALBUM' then 'Carousel'
        when media_type = 'VIDEO' then 'Video'
        when media_type = 'IMAGE' then 'Image'
        else 'Other'
    end as content_format,
    caption,
    permalink,
    shortcode,
    like_count,
    comments_count,
    is_comment_enabled,
    extracted_at
from deduped
where row_rank = 1


with 3type_table as (
    select
    member_id,
    init_date,
    country_code,
    -- 'SAA' AS country_code,
    ad_event,
    ad_time
    from
    sahm_ads.ads_sa_data_member_appsflyer_3type_di
),


af_all_member as (
    select
    member_id, count(1) as pcnt
    from
    3type_table
    group by
    member_id
),

-- 关联注册事件
reg_event as (
    select
    member_id ,
    if(init_date < '2025-09-01', 'SAU', country_code) as country_code,
    init_date,
    row_number() over(partition by member_id order by ad_time desc) as rn
    from
    3type_table
    where
    ad_event = 1
),


-- 关联开户事件
open_event as (
    select
    member_id ,
    if(init_date < '2025-09-01', 'SAU', country_code) as country_code,
    init_date,
    row_number() over(partition by member_id order by ad_time desc) as rn
    from
    3type_table
    where
    ad_event = 2
),

-- 关联入资事件
deposit_event as (
    select
    member_id ,
    if(init_date < '2025-09-01', 'SAU', country_code) as country_code,
    init_date,
    row_number() over(partition by member_id order by ad_time desc) as rn
    from
    3type_table
    where
    ad_event = 4
)


insert overwrite table sahm_ads.ads_sa_data_member_appsflyer_3type_country_df
select
 a.member_id
,b.country_code as reg_country_code
,c.country_code as open_country_code
,d.country_code as deposit_country_code
,'system'           AS created_by
,'system'           AS updated_by
,date_format(CURRENT_TIMESTAMP(),'yyyy-MM-dd HH:mm:ss') AS created_time
,date_format(CURRENT_TIMESTAMP(),'yyyy-MM-dd HH:mm:ss') AS updated_time
from
af_all_member a
left join
(select member_id, country_code from reg_event where rn = 1) b
on
a.member_id = b.member_id
left join
(select member_id, country_code from open_event where rn = 1) c
on
a.member_id = c.member_id
left join
(select member_id, country_code from deposit_event where rn = 1) d
on
a.member_id = d.member_id


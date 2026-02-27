-- 每日执行，基于t-1日最新的AF激活事件 合并 t-1日当日的数据 再写入目标表的临时表
with af_base as (
    select
        init_date
        ,appsflyer_id
        ,member_id
        ,channel_id
        ,ad_partner
        ,ad_campaign
        ,ad_agency
        ,ad_campaign_id
        ,ad_time as install_time
        ,ad_event
        ,created_by
        ,updated_by
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
        ,network_account_id
        ,country_code
        ,adset_id
    from
        sahm_ads.ads_sa_data_member_appsflyer_di
    where
        -- ds = "${start_date}"
        ds >= "${start_date}"
        and ds <= "${end_date}"
),

af_install_df as (
    select * from af_base
    where ad_event = 0
),

af_register_df as (
    select * from af_base
    where ad_event = 1
),


af_install_all_df as (
    -- 20250327 modified by theo.zeng  支持调度传参指定天数后重跑历史数据
    (select * from sahm_ads.ads_sa_data_member_appsflyer_only_install_df
              where init_date < "${start_date}" )
    union all
    (
    select
        init_date
        ,appsflyer_id
        ,member_id
        ,channel_id
        ,ad_partner
        ,ad_campaign
        ,ad_agency
        ,ad_campaign_id
        ,install_time
        ,created_by
        ,updated_by
        ,cast(created_time as timestamp) as created_time
        ,cast(updated_time as timestamp) as updated_time
        ,network_account_id
        ,country_code
        ,adset_id
    from
        af_install_df
    )
),


-- 因为初始化的AF激活事件表，是用原始AF激活事件左关联AF注册事件，
-- 所以存在一个唯一的激活事件的af_id，左关联后会发散出1条以上的记录，每个记录的member_id不同(该处理是为了解决一个设备有多个手机号注册开户的情况)
-- 但是在每日增量AF激活事件数据合并历史全量AF表后，需要每个af_id只保留一条，然后再和当日增量AF注册事件做关联
rank_ad_all_df as (
    select
        ROW_NUMBER() OVER (
            PARTITION BY appsflyer_id order by member_id desc
        ) AS rn,
        *
    from af_install_all_df
),


rank_ad_distinct_afid_df as (
    select * from rank_ad_all_df
    where rn = 1
),


ad_isnull_mmid_df as (
    select * from rank_ad_distinct_afid_df
    where member_id is null
),

ad_notnull_mmid_df as (
    select * from rank_ad_distinct_afid_df
    where member_id is not null
),


only_new_af_isnull_mmid_df as (
    select
        a.init_date
        ,a.appsflyer_id
        ,b.member_id
        ,a.channel_id
        ,a.ad_partner
        ,a.ad_campaign
        ,a.ad_agency
        ,a.ad_campaign_id
        ,a.install_time
        ,a.created_by
        ,a.updated_by
        ,a.network_account_id
        ,a.country_code
        ,a.adset_id
    from
        ad_isnull_mmid_df a
    left join
        af_register_df b
    on
        a.appsflyer_id = b.appsflyer_id
),

only_new_af_notnull_mmid_df as (
    select
        a.init_date
        ,a.appsflyer_id
        ,b.member_id
        ,a.channel_id
        ,a.ad_partner
        ,a.ad_campaign
        ,a.ad_agency
        ,a.ad_campaign_id
        ,a.install_time
        ,a.created_by
        ,a.updated_by
        ,a.network_account_id
        ,a.country_code
        ,a.adset_id
    from
        ad_notnull_mmid_df a
    left join
        af_register_df b
    on
        a.appsflyer_id = b.appsflyer_id

),


only_new_af_merge_df as (
    select * from only_new_af_isnull_mmid_df
    union
    select * from only_new_af_notnull_mmid_df where member_id is not null
),




result as (
select
    init_date
    ,appsflyer_id
    ,member_id
    ,channel_id
    ,ad_partner
    ,ad_campaign
    ,ad_agency
    ,ad_campaign_id
    ,install_time
    ,created_by
    ,updated_by
    ,network_account_id
    ,country_code
    ,adset_id
from
    af_install_all_df
where
    member_id is not null
    -- 0327 modified by zengsy
    and init_date < "${start_date}"
union

select
    init_date
    ,appsflyer_id
    ,member_id
    ,channel_id
    ,ad_partner
    ,ad_campaign
    ,ad_agency
    ,ad_campaign_id
    ,install_time
    ,created_by
    ,updated_by
    ,network_account_id
    ,country_code
    ,adset_id
from
    only_new_af_merge_df
)

insert overwrite table sahm_ads.ads_sa_data_member_appsflyer_only_install_df
select
    init_date
    ,appsflyer_id
    ,member_id
    ,channel_id
    ,ad_partner
    ,ad_campaign
    ,ad_agency
    ,ad_campaign_id
    ,install_time
    ,created_by
    ,updated_by
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
    ,network_account_id
    ,country_code
    ,adset_id
from
    result
;


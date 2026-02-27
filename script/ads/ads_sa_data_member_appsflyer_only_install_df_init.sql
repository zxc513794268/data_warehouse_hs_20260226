-- 基于ads的表过滤出激活事件记录（初始化执行，日期从2023-10-26至初始化前一天）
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
        ,''
        ,''
        ,''
        ,''
    from
        sahm_ads.ads_sa_data_member_appsflyer_di
    where
        -- and ds <= "${end_date}" and ds >= "${start_date}"
        ds <= '2024-11-12' and ds >= "2023-10-26"
),

af_install_df as (
    select * from af_base
    where ad_event = 0
),

af_register_df as (
    select * from af_base
    where ad_event = 1
)


insert overwrite table sahm_ads.ads_sa_data_member_appsflyer_only_install_df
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
    ,a.created_time
    ,a.updated_time
    ,''
    ,''
    ,''
    ,''
from
    af_install_df a
left join
    af_register_df b
on
    a.appsflyer_id = b.appsflyer_id
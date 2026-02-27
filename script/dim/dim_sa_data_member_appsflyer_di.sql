-- union all 版本
-- 子查询1，Sahm广告渠道表，处理内容：ad_partner 配置的 none 转化为空字符串
with channel_ids as (
    select
        channel_id,
        ad_partner,
        ad_campaign_id,
        ad_agency,
        network_account_id,
        ds
    from
        sahm_dim.dim_sa_chn_appsflyer_refine_data_matched_di
    where
        1=1
        and provider = 2
        and ds >= "${start_date}"
        and ds <= "${end_date}"
),

-- 子查询2，AF事件明细表，处理内容：对当日所有事件通过row_number生成唯一id
af_event as (
    select
        ROW_NUMBER() OVER (order by appsflyer_id asc) AS unique_id
       ,ds
       ,appsflyer_id
       ,event_name
       ,event_value
       ,media_source
       ,campaign
       ,campaign_id
       ,partner
       ,event_time
       ,event_revenue_usd
       ,network_account_id
       ,country_code
       ,adset_id
    from sahm_ads.ads_sa_appsflyer_in_app_events_report_di
    where
      ds >= "${start_date}"
      and ds <= "${end_date}"
),

-- 关联广告四要素匹配的渠道号结果表
af_event_with_channel as (
    select
         a.unique_id
        ,a.ds as init_date
        ,a.appsflyer_id
        ,a.event_name
        ,a.event_value
        -- 新匹配的渠道号
        ,coalesce(b.channel_id, 'no_match') as channel_id
        ,a.media_source
        ,a.campaign
        ,a.campaign_id
        ,a.partner
        ,a.event_time
        ,a.event_revenue_usd
        ,'1' as priority_rank
        ,'1' as priority
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
        -- 新增两个字段
        ,a.network_account_id
        ,a.country_code
        ,a.adset_id
        ,a.ds
    from
        af_event a
    left join
        channel_ids b
    on
        a.media_source = b.ad_partner
        and a.partner = b.ad_agency
        and a.campaign_id = b.ad_campaign_id
        and a.network_account_id = b.network_account_id
        -- 默认重跑近7天数据，新拉取的这7天广告事件要和最新渠道号表的对应分区匹配渠道号
        and a.ds = b.ds
)



-- 插入语句，将事件对应优先级最高的渠道号作为最后结果写入结果表
INSERT OVERWRITE TABLE sahm_dim.dim_sa_data_member_appsflyer_di
PARTITION (ds)
SELECT
   unique_id
  ,init_date
  ,appsflyer_id
  ,event_name
  ,event_value
  ,channel_id
  ,media_source
  ,campaign
  ,campaign_id
  ,partner
  ,event_time
  ,event_revenue_usd
  ,priority_rank
  ,priority
  ,created_time
  ,updated_time
  ,network_account_id
  ,country_code
  ,adset_id
  ,ds
FROM af_event_with_channel;


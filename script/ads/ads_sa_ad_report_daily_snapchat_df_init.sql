-- set hive.exec.dynamic.partition.mode=nonstrict;
-- 子查询1，Sahm广告渠道表，处理内容：ad_partner 配置的 none 转化为空字符串
with sahm_rule as (
    -- Sahm广告渠道表
    select
        channel_id,
        case ad_partner when 'none' then '' else ad_partner end as ad_partner,
        ad_campaign_id,
        ad_agency
    from
        sahm_dwd.dwd_sas_pub_market_channel_ad_df
    where
        deleted=0
),

-- 子查询2，AF事件明细表，处理内容：对当日所有事件通过row_number生成唯一id
ad_event AS(
SELECT
    concat(report_date,media_platform,campaign_id,ad_group_id,ad_id) AS unique_id,
    ds,
    CASE
        WHEN media_platform = 'Snapchat Ads' THEN 'snapchat_int'
        ELSE media_platform
        END AS media_source,
    media_platform AS origin_media_source,
    agent_name AS origin_partner,
    campaign_id AS origin_campaign_id,
    account_id,
    account_name,
    ad_group_id,
    ad_group_name,
    ad_id,
    ad_name,
    ad_status,
    landing_page_urls,
    agent_name AS partner,
    campaign_id,
    campaign_name AS campaign,
    book_cost,
    currency,
    impression_cnt,
    click_cnt,
    ad_conversions_cnt,
    report_date
FROM
    sahm_dwd.dwd_sa_ad_report_daily_snapchat_di
WHERE
    -- 0716 做snapchat数据初始化 start_date为上线当日t-1日期
    ds <= "${start_date}"
    -- and media_platform = 'Apple Search Ads'
    -- 避免dwd表每日分区包含近7日或30日数据导致数据重复的问题
    and ds = report_date
),

-- 子查询3，按优先级为1的匹配规则，对所有事件匹配渠道号
step1 as (
SELECT
     t.unique_id
    ,t.ds init_date
    ,t_chn.channel_id as channel_id
    ,t.media_source
    ,t.origin_media_source
    ,t.origin_partner
    ,t.origin_campaign_id
    ,t.account_id
    ,t.account_name
    ,t.ad_group_id
    ,t.ad_group_name
    ,t.ad_id
    ,t.ad_name
    ,t.ad_status
    ,t.landing_page_urls
    ,t.campaign
    ,t.campaign_id
    ,t.partner
    ,t.book_cost
    ,t.currency
    ,t.impression_cnt
    ,t.click_cnt
    ,t.ad_conversions_cnt
    ,t.report_date
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
    ,'1' as priority
FROM
    ad_event t
INNER JOIN
    sahm_rule t_chn
on
    upper(t.media_source) = upper(t_chn.ad_partner)
    and upper(t.campaign_id)=upper(t_chn.ad_campaign_id)
    and upper(t.partner)=upper(t_chn.ad_agency)
),

-- 子查询4，按优先级为2的匹配规则，对所有事件匹配渠道号
step2 as (
SELECT
   t.unique_id
   ,t.ds init_date
   ,t_chn.channel_id as channel_id
   ,t.media_source
   ,t.origin_media_source
   ,t.origin_partner
   ,t.origin_campaign_id
   ,t.account_id
   ,t.account_name
   ,t.ad_group_id
   ,t.ad_group_name
   ,t.ad_id
   ,t.ad_name
   ,t.ad_status
   ,t.landing_page_urls
   ,t.campaign
   ,t.campaign_id
   ,t.partner
   ,t.book_cost
   ,t.currency
   ,t.impression_cnt
   ,t.click_cnt
   ,t.ad_conversions_cnt
   ,t.report_date
   ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
   ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
   ,'2' as priority
FROM
    ( select
        taf.unique_id
        ,taf.ds
        ,taf.media_source
        ,taf.origin_media_source
        ,taf.origin_partner
        ,taf.origin_campaign_id
        ,taf.account_id
        ,taf.account_name
        ,taf.ad_group_id
        ,taf.ad_group_name
        ,taf.ad_id
        ,taf.ad_name
        ,taf.ad_status
        ,taf.landing_page_urls
        ,taf.campaign
        ,taf.campaign_id
        ,taf.book_cost
        ,taf.currency
        ,taf.impression_cnt
        ,taf.click_cnt
        ,taf.ad_conversions_cnt
        ,taf.report_date
        -- 强制af_prt赋值为空
        ,'' as partner
      from
        ad_event taf
      where
        taf.campaign_id is not null
    ) t
INNER JOIN
    sahm_rule t_chn
on
    upper(t.media_source) = upper(t_chn.ad_partner)
    and upper(t.campaign_id)=upper(t_chn.ad_campaign_id)
    and upper(t.partner)=upper(t_chn.ad_agency)
),

-- 子查询5，按优先级为3的匹配规则，对所有事件匹配渠道号
step3 as (
SELECT
    t.unique_id
    ,t.ds init_date
    ,t_chn.channel_id as channel_id
    ,t.media_source
    ,t.origin_media_source
    ,t.origin_partner
    ,t.origin_campaign_id
    ,t.account_id
    ,t.account_name
    ,t.ad_group_id
    ,t.ad_group_name
    ,t.ad_id
    ,t.ad_name
    ,t.ad_status
    ,t.landing_page_urls
    ,t.campaign
    ,t.campaign_id
    ,t.partner
    ,t.book_cost
    ,t.currency
    ,t.impression_cnt
    ,t.click_cnt
    ,t.ad_conversions_cnt
    ,t.report_date
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
    ,'3' as priority
FROM
    ( select
        taf.unique_id
        ,taf.ds
        -- 强制media_source赋值为空
        ,taf.origin_media_source
        ,taf.origin_partner
        ,taf.origin_campaign_id
        ,taf.account_id
        ,taf.account_name
        ,taf.ad_group_id
        ,taf.ad_group_name
        ,taf.ad_id
        ,taf.ad_name
        ,taf.ad_status
        ,taf.landing_page_urls
        ,'' as media_source
        ,taf.campaign
        ,taf.campaign_id
        ,taf.partner
        ,taf.book_cost
        ,taf.currency
        ,taf.impression_cnt
        ,taf.click_cnt
        ,taf.ad_conversions_cnt
        ,taf.report_date
      from
         ad_event taf
      where
         taf.partner is not null
    ) t
INNER JOIN
    sahm_rule t_chn
on
    upper(t.media_source) = upper(t_chn.ad_partner)
    and upper(t.campaign_id)=upper(t_chn.ad_campaign_id)
    and upper(t.partner)=upper(t_chn.ad_agency)
)
,

-- 子查询6，按优先级为4的匹配规则，对所有事件匹配渠道号
step4 as (
SELECT
    t.unique_id
    ,t.ds init_date
    ,t_chn.channel_id as channel_id
    ,t.media_source
    ,t.origin_media_source
    ,t.origin_partner
    ,t.origin_campaign_id
    ,t.account_id
    ,t.account_name
    ,t.ad_group_id
    ,t.ad_group_name
    ,t.ad_id
    ,t.ad_name
    ,t.ad_status
    ,t.landing_page_urls
    ,t.campaign
    ,t.campaign_id
    ,t.partner
    ,t.book_cost
    ,t.currency
    ,t.impression_cnt
    ,t.click_cnt
    ,t.ad_conversions_cnt
    ,t.report_date
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
    ,'4' as priority
FROM
    ( select
        taf.unique_id
        ,taf.ds
        ,taf.media_source
        ,taf.origin_media_source
        ,taf.origin_partner
        ,taf.origin_campaign_id
        ,taf.account_id
        ,taf.account_name
        ,taf.ad_group_id
        ,taf.ad_group_name
        ,taf.ad_id
        ,taf.ad_name
        ,taf.ad_status
        ,taf.landing_page_urls
        ,taf.campaign
        -- 强制campaign_id赋值为空
        ,'' as campaign_id
        ,taf.partner
        ,taf.book_cost
        ,taf.currency
        ,taf.impression_cnt
        ,taf.click_cnt
        ,taf.ad_conversions_cnt
        ,taf.report_date
      from
          ad_event taf
      where
          taf.campaign_id is not null and taf.partner is not null
    ) t
INNER JOIN
    sahm_rule t_chn
on
    upper(t.media_source) = upper(t_chn.ad_partner)
    and upper(t.campaign_id)=upper(t_chn.ad_campaign_id)
    and upper(t.partner)=upper(t_chn.ad_agency)
),

-- 子查询7，按优先级为5的匹配规则，对所有事件匹配渠道号
step5 as (
SELECT
    t.unique_id
    ,t.ds init_date
    ,t_chn.channel_id as channel_id
    ,t.media_source
    ,t.origin_media_source
    ,t.origin_partner
    ,t.origin_campaign_id
    ,t.account_id
    ,t.account_name
    ,t.ad_group_id
    ,t.ad_group_name
    ,t.ad_id
    ,t.ad_name
    ,t.ad_status
    ,t.landing_page_urls
    ,t.campaign
    ,t.campaign_id
    ,t.partner
    ,t.book_cost
    ,t.currency
    ,t.impression_cnt
    ,t.click_cnt
    ,t.ad_conversions_cnt
    ,t.report_date
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
    ,'5' as priority
FROM
    ( select
        taf.unique_id
        ,taf.ds
        -- 强制media_source赋值为空
        ,'' as media_source
        ,taf.origin_media_source
        ,taf.origin_partner
        ,taf.origin_campaign_id
        ,taf.account_id
        ,taf.account_name
        ,taf.ad_group_id
        ,taf.ad_group_name
        ,taf.ad_id
        ,taf.ad_name
        ,taf.ad_status
        ,taf.landing_page_urls
        ,taf.campaign
        -- 强制campaign_id赋值为空
        ,'' as campaign_id
        ,taf.partner
        ,taf.book_cost
        ,taf.currency
        ,taf.impression_cnt
        ,taf.click_cnt
        ,taf.ad_conversions_cnt
        ,taf.report_date
      from
          ad_event taf
      where
          taf.campaign_id is not null and taf.partner is not null
    ) t
INNER JOIN
    sahm_rule t_chn
on
    upper(t.media_source) = upper(t_chn.ad_partner)
    and upper(t.campaign_id)=upper(t_chn.ad_campaign_id)
    and upper(t.partner)=upper(t_chn.ad_agency)

),

-- 子查询8，按优先级为6的匹配规则，对所有事件匹配渠道号
step6 as (
SELECT
    t.unique_id
    ,t.ds init_date
    ,t_chn.channel_id as channel_id
    ,t.media_source
    ,t.origin_media_source
    ,t.origin_partner
    ,t.origin_campaign_id
    ,t.account_id
    ,t.account_name
    ,t.ad_group_id
    ,t.ad_group_name
    ,t.ad_id
    ,t.ad_name
    ,t.ad_status
    ,t.landing_page_urls
    ,t.campaign
    ,t.campaign_id
    ,t.partner
    ,t.book_cost
    ,t.currency
    ,t.impression_cnt
    ,t.click_cnt
    ,t.ad_conversions_cnt
    ,t.report_date
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
    ,'6' as priority
FROM
    ( select
        taf.unique_id
        ,taf.ds
        ,taf.media_source
        ,taf.origin_media_source
        ,taf.origin_partner
        ,taf.origin_campaign_id
        ,taf.account_id
        ,taf.account_name
        ,taf.ad_group_id
        ,taf.ad_group_name
        ,taf.ad_id
        ,taf.ad_name
        ,taf.ad_status
        ,taf.landing_page_urls
        ,taf.campaign
        -- 强制campaign_id赋值为空
        ,'' as campaign_id
        -- 强制partner赋值为空
        ,'' as partner
        ,taf.book_cost
        ,taf.currency
        ,taf.impression_cnt
        ,taf.click_cnt
        ,taf.ad_conversions_cnt
        ,taf.report_date
      from
          ad_event taf
    ) t
INNER JOIN
    sahm_rule t_chn
on
    upper(t.media_source) = upper(t_chn.ad_partner)
    and upper(t.campaign_id)=upper(t_chn.ad_campaign_id)
    and upper(t.partner)=upper(t_chn.ad_agency)
),


-- 子查询9，按优先级为7的匹配规则，对所有事件匹配渠道号
step7 as (
SELECT
    t.unique_id
    ,t.ds init_date
    ,1110616 as channel_id
    ,t.media_source
    ,t.origin_media_source
    ,t.origin_partner
    ,t.origin_campaign_id
    ,t.account_id
    ,t.account_name
    ,t.ad_group_id
    ,t.ad_group_name
    ,t.ad_id
    ,t.ad_name
    ,t.ad_status
    ,t.landing_page_urls
    ,t.campaign
    ,t.campaign_id
    ,t.partner
    ,t.book_cost
    ,t.currency
    ,t.impression_cnt
    ,t.click_cnt
    ,t.ad_conversions_cnt
    ,t.report_date
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
    ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
    ,'7' as priority
FROM
    ( select
          *
      from
          ad_event taf
    ) t
),


-- 子查询10，将7个优先级分别匹配到的渠道号的事件union all汇总
combined_steps as (
    select * from step1
    union all
    select * from step2
    union all
    select * from step3
    union all
    select * from step4
    union all
    select * from step5
    union all
    select * from step6
    union all
    select * from step7
),

-- 子查询11，将汇总的事件按唯一id分组，并按优先级升序排序
result_rank as (
select
    tf7.unique_id
    ,tf7.init_date
    ,tf7.channel_id
    ,tf7.media_source
    ,tf7.origin_media_source
    ,tf7.origin_partner
    ,tf7.origin_campaign_id
    ,tf7.account_id
    ,tf7.account_name
    ,tf7.ad_group_id
    ,tf7.ad_group_name
    ,tf7.ad_id
    ,tf7.ad_name
    ,tf7.ad_status
    ,tf7.landing_page_urls
    ,tf7.campaign
    ,tf7.campaign_id
    ,tf7.partner
    ,tf7.book_cost
    ,tf7.currency
    ,tf7.impression_cnt
    ,tf7.click_cnt
    ,tf7.ad_conversions_cnt
    ,row_number() over (partition by tf7.unique_id order by tf7.priority asc) as priority_rank
    ,tf7.priority
    ,tf7.report_date
    ,tf7.created_time
    ,tf7.updated_time
FROM
    combined_steps tf7
),


result_origin as (
SELECT
    unique_id,
    init_date,
    -- 判断agent_name，如果是数值，则直接作为渠道号
    if(origin_partner rlike '^\\d{7}$', regexp_extract(landing_page_urls, '(_scnl=([^&]+))', 2), channel_id) as channel_id,
    -- 1231变更，如果是数值，则代表广告类型是谷歌sem，需要从url中解析&_pid=之后的部分作为广告平台名称
    -- origin_media_source as media_platform,
    if(origin_partner rlike '^\\d{7}$', regexp_extract(landing_page_urls, '(_pid=([^&]+))', 2), origin_media_source) as media_platform,
    account_id,
    account_name,
    ad_group_id,
    ad_group_name,
    ad_id,
    ad_name,
    ad_status,
    landing_page_urls,
    -- partner as agent_name,
    -- 判断agent_name，如果是数值，代表的是渠道号，则这里要置为空
    if(origin_partner rlike '^\\d{7}$', null, origin_partner) as agent_name,
    -- campaign_id,
    origin_campaign_id as campaign_id,
    campaign as campaign_name,
    book_cost,
    impression_cnt,
    click_cnt,
    ad_conversions_cnt,
    -- 投放明细数据原始日期
    ad_conversions_cnt as ad_conversions_cnt_weekend,
    ad_conversions_cnt as ad_conversions_cnt_monthend,
    ad_conversions_cnt as ad_conversions_cnt_current,
    report_date,
    -- 1231新增 广告类型标记
    CASE
         WHEN campaign REGEXP '^[0-9]+_.*' THEN 'googel_ads_sem'
         ELSE ''
    END AS ad_type,
    created_time,
    updated_time
from
    result_rank
where
    priority_rank = 1
)



-- ！！！！每日增量数据执行脚本
insert overwrite table sahm_ads.ads_sa_ad_report_daily_snapchat_df
select * from result_origin

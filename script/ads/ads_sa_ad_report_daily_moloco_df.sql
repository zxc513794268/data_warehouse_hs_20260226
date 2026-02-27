-- set hive.exec.dynamic.partition.mode=nonstrict;
-- 广告四要素匹配的渠道号表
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
        and ds = "${start_date}"
),

-- 子查询2，AF事件明细表，处理内容：对当日所有事件通过row_number生成唯一id
ad_event AS(
SELECT
    concat(report_date,media_platform,campaign_id,ad_group_id,ad_id,country) AS unique_id,
    ds,
    CASE
        WHEN media_platform = 'Moloco Ads' THEN 'moloco_int'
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
    report_date,
    country as country_code
FROM
    sahm_dwd.dwd_sa_ad_report_daily_moloco_di
WHERE
    ds = "${start_date}"
),


-- 对所有事件匹配渠道号
ad_event_with_channelid as (
SELECT
     t.unique_id
    ,t.ds as init_date
    ,b.channel_id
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
    ,country_code
FROM
    ( select
          *
      from
          ad_event
    ) t
    left join
        channel_ids b
    on
        t.media_source = b.ad_partner
        and t.partner = b.ad_agency
        and t.campaign_id = b.ad_campaign_id
        -- 20251030 更新 6个ADS广告平台仅moloco在匹配渠道号时只使用三要素，因为ads平台能拉到广告账号id，但af拉不到
        -- and t.account_id = b.network_account_id
        and t.ds = b.ds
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
    updated_time,
    country_code
from
    ad_event_with_channelid
)





-- ！！！！每日增量数据执行脚本
insert overwrite table sahm_ads.ads_sa_ad_report_daily_moloco_df
select
    t1.unique_id,
    t1.init_date,
    -- t1.channel_id,
    COALESCE(t2.channel_id, t1.channel_id) AS channel_id,
    t1.media_platform,
    t1.account_id,
    t1.account_name,
    t1.ad_group_id,
    t1.ad_group_name,
    t1.ad_id,
    t1.ad_name,
    t1.ad_status,
    t1.landing_page_urls,
    t1.agent_name,
    t1.campaign_id,
    t1.campaign_name,
    t1.book_cost,
    t1.impression_cnt,
    t1.click_cnt,
    t1.ad_conversions_cnt,
    -- 20241231 新增 计算 转化数_周 指标
    case when
        (
          t2.init_date >= date_add(next_day(t1.report_date,'SU'),-7)
          and t2.init_date <= date_add(next_day(t1.report_date,'SU'),-1)
        ) and t2.ad_conversions_cnt is not null
    then
        t2.ad_conversions_cnt
    else
        t1.ad_conversions_cnt_weekend
    end as ad_conversions_cnt_weekend,

    -- 计算 转化数_月末 指标
    case when
        (DATE_FORMAT(t1.report_date, 'yyyy-MM') = DATE_FORMAT(date_sub(t2.init_date, 1), 'yyyy-MM')) and t2.ad_conversions_cnt is not null
    then
        t2.ad_conversions_cnt
    else
        t1.ad_conversions_cnt_monthend
    end as ad_conversions_cnt_monthend,
    if(t2.ad_conversions_cnt is not null, t2.ad_conversions_cnt, t1.ad_conversions_cnt_current) as ad_conversions_cnt_current,
    t1.report_date,
    t1.ad_type,
    t1.created_time,
    t1.updated_time,
    t1.country_code
from
    (
        select
            unique_id,
            init_date,
            cast(channel_id as string) as channel_id,
            media_platform,
            account_id,
            account_name,
            ad_group_id,
            ad_group_name,
            ad_id,
            ad_name,
            ad_status,
            landing_page_urls,
            agent_name,
            campaign_id,
            campaign_name,
            book_cost,
            impression_cnt,
            click_cnt,
            ad_conversions_cnt,
            ad_conversions_cnt_weekend,
            ad_conversions_cnt_monthend,
            ad_conversions_cnt_current,
            -- 投放明细数据原始日期
            report_date,
            ad_type,
            cast(created_time as string) as created_time,
            cast(updated_time as string) as updated_time,
            country_code
        from
            sahm_ads.ads_sa_ad_report_daily_moloco_df
        where
            report_date < "${start_date}"
        union all
        (
        select * from
            result_origin
        where
            report_date = init_date)
        ) t1
left join
    (
    select * from result_origin
    ) t2
on
    t1.unique_id = t2.unique_id

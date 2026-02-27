-- #**************************************************************************************************
-- # Program Name          : mv_ads_sa_crm_ad_channel_member_data_di_history
-- # Program Version       : V1.00
-- # Function Description  : sahm_ads
-- # Business Description  : sahm appsflyer数据
-- # Parameter Description : 历史数据物化视图(由于离线日增数据同步SR时间不定,物化时间点刷新后最新一天T日只有实时数据)
-- # Execution Frequency   ：DAY(sahm SR当前刷新设置的时间是按北京时间刷新)
-- # Author                : theo.zeng
-- # Create Date           : 2025-05-29
-- # 基表数据有变化需初始化  :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_sa_crm_ad_channel_member_data_di_history;
-- # **************************************************************************************************
drop MATERIALIZED VIEW sahm_ads.mv_ads_sa_crm_ad_channel_member_data_di_history;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_sa_crm_ad_channel_member_data_di_history
COMMENT "AF广告数据历史数据物化视图"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
REFRESH ASYNC START('2025-04-15 05:00:01')  EVERY (interval 1 day)
AS
with in_app_event as
(
       SELECT  substr(get_json_string(eventvalue,'$.rID'),1,(length(get_json_string(eventvalue,'$.rID'))) - 5)     AS member_id
              ,date(eventtime)                                                                                     AS init_date
              ,date_format(substr(eventtime,1,19),'%Y-%m-%d %H:%i:%s')                                             AS ad_time
              ,CASE (get_json_string(eventvalue,'$.Market')) WHEN 'US' THEN 'P' WHEN 'Saudi' THEN 'SA' ELSE '' END AS market
              ,ifnull(campaign,'')                                                                                 AS ad_campaign
              ,case when isretargeting='true' and coalesce(campaignid,'')='' and date(eventtime)>='2025-11-27' then retargetingconversiontype else campaignid end  AS ad_campaign_id
              ,ifnull(mediasource,'none')                                                                          AS ad_partner
              ,ifnull(partner,'')                                                                                  AS ad_agency
              ,ifnull(channel,'')                                                                                  AS ad_channel_name
              ,CASE
                     WHEN (eventname = 'app_sign_in_new_user') THEN 1
                     when (eventname = 'firstAssetsSuccess') THEN 4
                     ELSE 2 END                                                                                    AS ad_event
              ,attributedtouchtype                                                                                 AS ad_touch_type
              ,attributedtouchtime                                                                                 AS ad_touch_time
              ,installtime                                                                                         AS install_time
              ,appsflyerid                                                                                         AS appsflyer_id
              ,countryCode                                                                                         AS country_code
              ,networkaccountid                                                                                    AS network_account_id
              ,afadsetid                                                                                           AS adset_id
              ,1                                                                                                   AS ad_type
       FROM

       (
        -- 0528 增加清洗逻辑代替原实时表 sahm_dwd.dwd_af_in_app_events_inc
        select *
        FROM (
          SELECT *,
                 ROW_NUMBER() OVER (
                   PARTITION BY appsflyerid,
                                CASE WHEN eventname = 're-attribution' THEN 'install' ELSE eventname END,
                                get_json_string(eventvalue, '$.Market'),
                                -- 增加日期字段
                                date(eventtime),
                                -- 0619 新增,修复相同af_id，但不同event_value的同终端应用内事件被当作重复上报事件异常删除的问题
                                eventvalue
                   ORDER BY
                     CASE
                         WHEN eventname IN ('install', 're-attribution') THEN
                              if(attributedtouchtime = '', installtime, attributedtouchtime)
                     END ASC,
                     CASE
                         WHEN eventname NOT IN ('install', 're-attribution') THEN
                              if(attributedtouchtime = '', installtime, attributedtouchtime)
                     END DESC,
                     eventtime ASC
                 ) AS rn
          FROM (
                select * from sahm_dwd.dwd_af_in_app_events_inc
                -- where appsflyerid = '1721202446249-4960842'
                -- order by eventtime desc  limit 10000
              )t
          where
          -- 0530 增加场景四再互动的激活事件的过滤条件，避免处理当日分区数据时不能清洗掉该脏数据
          !(COALESCE(retargetingconversiontype, '') = 're-engagement' and COALESCE(eventname, '') = 're-attribution')

        ) tt
        where rn = 1
       ) ttt

       WHERE appid IN ('com.vcfc.alsahm', 'id1630074503')
       AND date(eventtime)<current_date()
       AND eventname IN ('app_sign_in_new_user', 'accountOpenVerifySubmit', 'accSuccess','firstAssetsSuccess')
       AND ifnull(mediasource, 'null') != 'test'
       AND platform IN ('ios', 'android')
       AND substr(get_json_string(eventvalue,'$.rID'), -5) = substr(cast(cast(substr(get_json_string(eventvalue,'$.rID'), 1, length(get_json_string(eventvalue,'$.rID')) - 5) as bigint) * 9999 as string), 1, 5)
       AND length(get_json_string(eventvalue, '$.rID')) > 5
       AND eventtime IS NOT NULL
       AND campaign IS NOT NULL

)
SELECT  CAST(member_id AS BIGINT)                AS member_id
       ,CAST(ad_time AS DATETIME)                AS ad_time
       ,CAST(init_date AS DATE)                  AS init_date
       ,ad_event
       ,CAST(market AS VARCHAR(10))              AS market
       ,2                                        AS provider
       ,ad_campaign
       ,ad_campaign_id
       ,ad_partner
       ,ad_agency
       ,ad_channel_name
       ,ad_touch_type
       ,ad_touch_time
       ,install_time
       ,appsflyer_id
       ,country_code
       ,network_account_id
       ,adset_id
       ,ad_type
       ,current_timestamp()                      AS created_time
       ,current_timestamp()                      AS updated_time
FROM
(
    SELECT  member_id
            ,init_date
            ,ifnull(market,'')          AS market
            ,ifnull(ad_campaign,'')     AS ad_campaign
            ,ifnull(ad_campaign_id,'')  AS ad_campaign_id
            ,ifnull(ad_partner,'')      AS ad_partner
            ,ifnull(ad_agency,'')       AS ad_agency
            ,ifnull(ad_channel_name,'') AS ad_channel_name
            ,ad_event
            ,ad_time
            ,ad_touch_type
            ,ad_touch_time
            ,install_time
            ,appsflyer_id
            ,country_code
            ,network_account_id
            ,adset_id
            ,2                              AS ad_type
    FROM sahm_ads.ads_sa_crm_ad_channel_member_data_di
    where init_date<current_date()
    UNION ALL
    SELECT   a.member_id
            ,a.init_date
            ,a.market
            ,a.ad_campaign
            ,a.ad_campaign_id
            ,a.ad_partner
            ,a.ad_agency
            ,a.ad_channel_name
            ,a.ad_event
            ,a.ad_time
            ,a.ad_touch_type
            ,a.ad_touch_time
            ,a.install_time
            ,a.appsflyer_id
            ,a.country_code
            ,a.network_account_id
            ,a.adset_id
            ,a.ad_type
    FROM in_app_event a
    LEFT JOIN sahm_ads.ads_sa_crm_ad_channel_member_data_di  b
    on a.member_id=b.member_id and  a.market =b.market  and a.ad_event=b.ad_event and a.ad_time=b.ad_time
    where b.member_id is null
) t
ORDER BY member_id ASC,ad_time ASC, init_date ASC

set hive.exec.dynamic.partition.mode=nonstrict;

INSERT OVERWRITE TABLE sahm_ads.ads_sa_appsflyer_in_app_events_report_di PARTITION (ds)
SELECT
  attributed_touch_type,
  attributed_touch_time,
  install_time,
  event_time,
  -- event_name,
  CASE WHEN event_name = 're-attribution' THEN 'install' ELSE event_name END as event_name,
  event_value,
  event_revenue,
  event_revenue_currency,
  event_revenue_usd,
  event_source,
  is_receipt_validated,
  partner,
  media_source,
  channel,
  keywords,
  campaign,
  case when is_retargeting='true' and coalesce(campaign_id,'')='' and ds>='2025-11-27' then retargeting_conversion_type else campaign_id end  AS campaign_id,
  adset,
  adset_id,
  ad,
  ad_id,
  ad_type,
  site_id,
  sub_site_id,
  sub_param_1,
  sub_param_2,
  sub_param_3,
  sub_param_4,
  sub_param_5,
  cost_model,
  cost_value,
  cost_currency,
  contributor_1_partner,
  contributor_1_media_source,
  contributor_1_campaign,
  contributor_1_touch_type,
  contributor_1_touch_time,
  contributor_2_partner,
  contributor_2_media_source,
  contributor_2_campaign,
  contributor_2_touch_type,
  contributor_2_touch_time,
  contributor_3_partner,
  contributor_3_media_source,
  contributor_3_campaign,
  contributor_3_touch_type,
  contributor_3_touch_time,
  region,
  country_code,
  state,
  city,
  postal_code,
  dma,
  ip,
  wifi,
  operator,
  carrier,
  language,
  appsflyer_id,
  advertising_id,
  idfa,
  android_id,
  customer_user_id,
  imei,
  idfv,
  platform,
  device_type,
  os_version,
  app_version,
  sdk_version,
  app_id,
  app_name,
  bundle_id,
  is_retargeting,
  retargeting_conversion_type,
  attribution_lookback,
  reengagement_window,
  is_primary_attribution,
  user_agent,
  http_referrer,
  original_url,
  source_inst,
  load_time,
  network_account_id,
  ds
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY appsflyer_id,
                        CASE WHEN event_name = 're-attribution' THEN 'install' ELSE event_name END,
                        -- 0528 新增分组字段 市场， 用于保留'accountOpenVerifySubmit', 'accSuccess' 这两种开户事件区分市场的情况，不同市场需要都保留一条
                        get_json_object(event_value, '$.Market'),
                        -- 增加日期字段，避免开窗去重跨天（与实时视图逻辑同步，离线数据调度仅跑当天不影响）
                        ds,
                        -- 0619 新增,修复相同af_id，但不同event_value的同终端应用内事件被当作重复上报事件异常删除的问题
                        event_value
           ORDER BY
             CASE
                 WHEN event_name IN ('install', 're-attribution') THEN
                      if(attributed_touch_time = '', install_time, attributed_touch_time)
             END ASC,
             CASE
                 WHEN event_name NOT IN ('install', 're-attribution') THEN
                      if(attributed_touch_time = '', install_time, attributed_touch_time)
             END DESC,
             -- 0528 新增统一的次级排序字段, 解决重复上报问题
             event_time ASC
         ) AS rn
  FROM sahm_dwd.dwd_sa_appsflyer_in_app_events_report_di
  where
      -- 0530 增加每日调度只跑当日数据增量写入中间表
      ds <= "${end_date}" and ds >= "${start_date}"
      -- 0530 增加场景四再互动的激活事件的过滤条件，避免处理当日分区数据时不能清洗掉该脏数据
      and !(COALESCE(retargeting_conversion_type, '') = 're-engagement' and COALESCE(event_name, '') = 're-attribution')
) t
WHERE rn = 1
ORDER BY appsflyer_id, event_name;

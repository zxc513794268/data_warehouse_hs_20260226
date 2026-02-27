-- 每月2号运行,更新上月广告ADS数据的成本消耗、曝光数、点击数,

-- 计算上一个自然月的首日和末日
WITH prev_month_date AS (
  SELECT
    to_date('${start_date}') AS run_dt,
    -- 上月第一天：先得到上上月最后一天，再 +1
    date_add(last_day(add_months(to_date('${start_date}'), -2)), 1) AS prev_month_first,
    -- 上月最后一天
    last_day(add_months(to_date('${start_date}'), -1))              AS prev_month_last
),

-- DWD：获取当天分区里近34天数据, 只取落在上一个自然月的 report_date
dwd_last_month_all AS (
  SELECT
      -- 与 ADS 一致的 unique_id 算法， 判断调度日期>=2025-10-01的,是因为9月之前的原始数据都不包含country字段，但0901拉回的分区里8月的数据包含country字段了
      concat(report_date, media_platform, campaign_id, ad_group_id, ad_id, CASE WHEN '${start_date}' >= '2025-10-01' THEN country ELSE '' END) AS unique_id,
      to_date(report_date) AS report_date,
      book_cost,
      impression_cnt,
      click_cnt
  FROM sahm_dwd.dwd_sa_ad_report_daily_di d
  CROSS JOIN prev_month_date p
  WHERE d.ds = '${start_date}'
    AND to_date(d.report_date) BETWEEN p.prev_month_first AND p.prev_month_last
)

-- 覆盖回写原表
INSERT OVERWRITE TABLE sahm_ads.ads_sa_ad_report_daily_df
SELECT
    a.unique_id,
    a.init_date,
    a.channel_id,
    a.media_platform,
    a.account_id,
    a.account_name,
    a.ad_group_id,
    a.ad_group_name,
    a.ad_id,
    a.ad_name,
    a.ad_status,
    a.landing_page_urls,
    a.agent_name,
    a.campaign_id,
    a.campaign_name,

    -- 只在“上一个自然月”的数据上，用 DWD 覆盖 3 个字段；其他月份保持原值
    CASE
      WHEN to_date(a.init_date) BETWEEN p.prev_month_first AND p.prev_month_last
        THEN COALESCE(d.book_cost, a.book_cost)
      ELSE a.book_cost
    END AS book_cost,

    CASE
      WHEN to_date(a.init_date) BETWEEN p.prev_month_first AND p.prev_month_last
        THEN COALESCE(d.impression_cnt, a.impression_cnt)
      ELSE a.impression_cnt
    END AS impression_cnt,

    CASE
      WHEN to_date(a.init_date) BETWEEN p.prev_month_first AND p.prev_month_last
        THEN COALESCE(d.click_cnt, a.click_cnt)
      ELSE a.click_cnt
    END AS click_cnt,

    -- 其余字段保持原值
    a.ad_conversions_cnt,
    a.ad_conversions_cnt_weekend,
    a.ad_conversions_cnt_monthend,
    a.ad_conversions_cnt_current,
    a.report_date,
    a.ad_type,
    a.created_time,
    a.updated_time,
    a.country_code
FROM
sahm_ads.ads_sa_ad_report_daily_df a
CROSS JOIN
prev_month_date p
LEFT JOIN
dwd_last_month_all d
ON
a.unique_id = d.unique_id
AND a.report_date = d.report_date
;

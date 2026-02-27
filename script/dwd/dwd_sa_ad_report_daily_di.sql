-- google apple广告投放统计明细数据-临时表
DROP TABLE IF EXISTS tmp_sahm_dwd.dwd_sa_ad_report_daily_di_tmp;
CREATE TABLE tmp_sahm_dwd.dwd_sa_ad_report_daily_di_tmp STORED AS PARQUET AS
SELECT report_date                                                                    -- 日期(yyyy-MM-dd)
     , media_platform                                                                 -- 媒体平台
     , agent_name                                                                     -- 代理商名称
     , account_id                                                                     -- 账号ID
     , account_name                                                                   -- 账号名称
     , campaign_id                                                                    -- 广告系列ID
     , campaign_name                                                                  -- 广告系列名称
     , ad_group_id                                                                    -- 广告组ID
     , ad_group_name                                                                  -- 广告组名称
     , ad_id                                                                          -- 广告ID
     , ad_name                                                                        -- 广告名称
     , ad_status                                                                      -- 投放状态
     , sum(IF(media_platform = 'Google Ads', book_cost / 1000000, book_cost)) AS book_cost -- 账面消耗
     , currency                                                                       -- 币种，如：USD
     , sum(impression_cnt) as impression_cnt                                                                 -- 展示数
     , sum(click_cnt) as click_cnt                                                                      -- 点击数
     , landing_page_urls                                                              -- 落地页链接集合,英文逗号拼接
     , sum(ad_conversions_cnt) as ad_conversions_cnt                                                             -- 转化数-当日
     , report_type
     , `current_timestamp`()                                             AS hive_load_time
     , country
     , ds                                                                             -- 分区日期
FROM sahm_ods.ods_sa_ad_report_daily_di t
WHERE ds >= '${start_date}'
  AND ds <= '${end_date}'
  AND media_platform = 'Google Ads'
  and (report_type = 'ad_campaign' or report_type = 'ad_group' or (report_type = 'ad' and ad_group_name rlike '^[0-9]{7}_'))
  and (t.book_cost>0 or t.impression_cnt>0 or t.click_cnt>0 or t.ad_conversions_cnt>0)
group by report_date
     , media_platform
     , agent_name
     , account_id
     , account_name
     , campaign_id
     , campaign_name
     , ad_group_id
     , ad_group_name
     , ad_id
     , ad_name
     , ad_status
     , currency
     , landing_page_urls
     , report_type
     , country
     , ds

union all

SELECT report_date                                                                    -- 日期(yyyy-MM-dd)
     , media_platform                                                                 -- 媒体平台
     , agent_name                                                                     -- 代理商名称
     , account_id                                                                     -- 账号ID
     , account_name                                                                   -- 账号名称
     , campaign_id                                                                    -- 广告系列ID
     , campaign_name                                                                  -- 广告系列名称
     , ad_group_id                                                                    -- 广告组ID
     , ad_group_name                                                                  -- 广告组名称
     , ad_id                                                                          -- 广告ID
     , ad_name                                                                        -- 广告名称
     , ad_status                                                                      -- 投放状态
     , sum(IF(media_platform = 'Google Ads', book_cost / 1000000, book_cost)) AS book_cost -- 账面消耗
     , currency                                                                       -- 币种，如：USD
     , sum(impression_cnt) as impression_cnt                                                                 -- 展示数
     , sum(click_cnt) as click_cnt                                                                      -- 点击数
     , landing_page_urls                                                              -- 落地页链接集合,英文逗号拼接
     , sum(ad_conversions_cnt) as ad_conversions_cnt                                                             -- 转化数-当日
     , report_type
     , `current_timestamp`()                                             AS hive_load_time
     , country
     , ds                                                                             -- 分区日期
FROM sahm_ods.ods_sa_ad_report_daily_apple_di
WHERE ds >= '${start_date}'
  AND ds <= '${end_date}'
group by report_date
       , media_platform
       , agent_name
       , account_id
       , account_name
       , campaign_id
       , campaign_name
       , ad_group_id
       , ad_group_name
       , ad_id
       , ad_name
       , ad_status
       , currency
       , landing_page_urls
       , report_type
       , country
       , ds
;

-- 写入正式表
INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_ad_report_daily_di PARTITION (ds)
SELECT report_date        -- 广告投放日期(yyyy-MM-dd)
     , media_platform     -- 媒体平台，[Google Ads,Apple Search Ads]
     , agent_name         -- 代理商名称
     , account_id         -- 账号ID
     , account_name       -- 账号名称
     , campaign_id        -- 广告系列ID
     , campaign_name      -- 广告系列名称
     , ad_group_id        -- 广告组ID
     , ad_group_name      -- 广告组名称
     , ad_id              -- 广告ID
     , ad_name            -- 广告名称
     , ad_status          -- 投放状态
     , book_cost          -- 账面消耗
     , currency           -- 币种，如：USD
     , impression_cnt     -- 展示数
     , click_cnt          -- 点击数
     , landing_page_urls  -- 落地页链接集合,英文逗号拼接
     , ad_conversions_cnt -- 转化数-截止当前
     , report_type        -- 拉取的报表类型：ad/group
     , hive_load_time     -- hive加载时间
     , (case when upper(t1.country) = 'UK' then 'GBR' else nvl(t2.alpha3_code,t1.country) end) as country
     , ds                 -- 调度日期（T-1
FROM tmp_sahm_dwd.dwd_sa_ad_report_daily_di_tmp t1
left join sahm_dwd.dwd_sas_pub_country_df t2
on t1.country = t2.alpha2_code;
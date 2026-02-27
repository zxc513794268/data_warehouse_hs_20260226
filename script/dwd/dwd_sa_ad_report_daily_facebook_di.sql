-- facebook广告投放统计明细数据-临时表
DROP TABLE IF EXISTS tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp;
CREATE TABLE tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp STORED AS PARQUET AS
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
     , sum(book_cost) as book_cost -- 账面消耗
     , currency                                                                       -- 币种，如：USD
     , sum(impression_cnt) as impression_cnt                                                                 -- 展示数
     , sum(click_cnt) as click_cnt                                                                      -- 点击数
     , landing_page_urls                                                              -- 落地页链接集合,英文逗号拼接
     , sum(ad_conversions_cnt) as ad_conversions_cnt                                                             -- 转化数-当日
     , report_type
     , `current_timestamp`()                                             AS hive_load_time
     , country
     , ds                                                                             -- 分区日期
FROM sahm_ods.ods_sa_ad_report_daily_facebook_di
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

DROP TABLE IF EXISTS tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp_02;
CREATE TABLE tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp_02 STORED AS PARQUET AS
select
    t1.report_date                                                                    -- 日期(yyyy-MM-dd)
     , t1.media_platform                                                                 -- 媒体平台
     , t1.agent_name                                                                     -- 代理商名称
     , t1.account_id                                                                     -- 账号ID
     , t1.account_name                                                                   -- 账号名称
     , t1.campaign_id                                                                    -- 广告系列ID
     , t1.campaign_name                                                                  -- 广告系列名称
     , t1.ad_group_id                                                                    -- 广告组ID
     , t1.ad_group_name                                                                  -- 广告组名称
     , t1.ad_id                                                                          -- 广告ID
     , t1.ad_name                                                                        -- 广告名称
     , t1.ad_status                                                                      -- 投放状态
     , nvl(t1.book_cost,0) + nvl(t2.book_cost,0) as book_cost -- 账面消耗
     , t1.currency                                                                       -- 币种，如：USD
     , nvl(t1.impression_cnt,0) + nvl(t2.impression_cnt,0) as impression_cnt                                                                 -- 展示数
     , nvl(t1.click_cnt,0) + nvl(t2.click_cnt,0) as click_cnt                                                                      -- 点击数
     , t1.landing_page_urls                                                              -- 落地页链接集合,英文逗号拼接
     , nvl(t1.ad_conversions_cnt,0) + nvl(t2.ad_conversions_cnt,0) as ad_conversions_cnt                                                             -- 转化数-当日
     , t1.report_type
     , t1.hive_load_time
     , t1.country
     , t1.ds
from (
    select
        *,
        row_number() over(partition by ds,report_date,media_platform,account_id,campaign_id,ad_group_id order by ad_conversions_cnt) rn
    from tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp where country !='unknown'
) t1
left join (select * from tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp where country ='unknown') t2
on t1.report_date=t2.report_date
and t1.media_platform = t2.media_platform
and t1.account_id=t2.account_id
and t1.campaign_id=t2.campaign_id
and t1.ad_group_id=t2.ad_group_id
and t1.ds=t2.ds
and t1.rn =1
;

DROP TABLE IF EXISTS tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp_03;
CREATE TABLE tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp_03 STORED AS PARQUET AS
select
    t1.report_date                                                                    -- 日期(yyyy-MM-dd)
     , t1.media_platform                                                                 -- 媒体平台
     , t1.agent_name                                                                     -- 代理商名称
     , t1.account_id                                                                     -- 账号ID
     , t1.account_name                                                                   -- 账号名称
     , t1.campaign_id                                                                    -- 广告系列ID
     , t1.campaign_name                                                                  -- 广告系列名称
     , t1.ad_group_id                                                                    -- 广告组ID
     , t1.ad_group_name                                                                  -- 广告组名称
     , t1.ad_id                                                                          -- 广告ID
     , t1.ad_name                                                                        -- 广告名称
     , t1.ad_status                                                                      -- 投放状态
     , t1.book_cost -- 账面消耗
     , t1.currency                                                                       -- 币种，如：USD
     , t1.impression_cnt                                                                 -- 展示数
     , t1.click_cnt                                                                      -- 点击数
     , t1.landing_page_urls                                                              -- 落地页链接集合,英文逗号拼接
     , t1.ad_conversions_cnt                                                             -- 转化数-当日
     , t1.report_type
     , t1.hive_load_time
     , 'SA' as country
     , t1.ds
from (select * from tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp where country ='unknown') t1
left join (select * from tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp where country !='unknown') t2
on t1.report_date=t2.report_date
and t1.media_platform = t2.media_platform
and t1.account_id=t2.account_id
and t1.campaign_id=t2.campaign_id
and t1.ad_group_id=t2.ad_group_id
and t1.ds=t2.ds
where nvl(t2.ad_group_id,'') = ''
;

-- 写入正式表
INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_ad_report_daily_facebook_di PARTITION (ds)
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
FROM (
     select * from tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp_02
     union all
     select * from tmp_sahm_dwd.dwd_sa_ad_report_daily_facebook_di_tmp_03
) t1
left join sahm_dwd.dwd_sas_pub_country_df t2
on t1.country = t2.alpha2_code;
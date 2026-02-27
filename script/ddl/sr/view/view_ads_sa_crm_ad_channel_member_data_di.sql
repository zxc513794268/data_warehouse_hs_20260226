-- #**************************************************************************************************
-- # Program Name          : view_ads_sa_crm_ad_channel_member_data_di
-- # Program Version       : V1.00
-- # Function Description  : sahm_ads
-- # Business Description  : sahm appsflyer数据
-- # Parameter Description : 逻辑视图(由于离线日增数据同步SR时间不定,每分钟刷新视图处理近两天数据)
-- # Execution Frequency   ：DAY
-- # Author                : Byron.wu
-- # Create Date           : 2025-04-14
-- # 基表数据有变化需初始化    :
-- # **************************************************************************************************
CREATE  VIEW  sahm_ads.view_ads_sa_crm_ad_channel_member_data_di
(
    `member_id`             comment '广告来源:1- branchIo(该来源当前弃用),2-AppsFlyer'
    , `init_date`           comment '数据日期:yyyy-MM-dd'
    , `ad_time`             comment '广告触发时间(对应上游eventtime)'
    , `ad_event`            comment '广告事件:1注册,2开户提交'
    , `market`              comment '市场:K-港股,P-美股，SA-沙股'
    , `provider`            comment '数据提供方'
    , `ad_campaign`         comment '广告系列活动(对应上游campaign)'
    , `ad_campaign_id`      comment '广告系列活动ID(对应上游campaignid)'
    , `ad_partner`          comment '广告父位(对应上游mediasource)'
    , `ad_agency`           comment '广告代理商(对应上游partner)'
    , `ad_channel_name`     comment '广告渠道名(对应上游Channel)'
    , `ad_touch_type`       comment '广告触达类型(对应attributed_touch_type值)'
    , `ad_touch_time`       comment '广告触达时间(对应attributed_touch_time值)'
    , `install_time`        comment '安装时间'
    , `appsflyer_id`        comment '广告原始id'
    , `country_code`        comment '广告国家码'
    , `network_account_id`  comment '广告账户ID'
    , `adset_id`            comment '广告组ID'
    , `ad_type`             comment '数据来源:1-实时,2-离线'
    , `created_time`        comment '创建时间'
    , `updated_time`        comment '更新时间'
) COMMENT "AF广告数据逻辑视图"
AS
SELECT  member_id
       ,init_date
       ,ad_time
       ,ad_event
       ,market
       ,provider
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
    SELECT   member_id
            ,init_date
            ,market
            ,provider
            ,ad_campaign
            ,ad_campaign_id
            ,ad_partner
            ,ad_agency
            ,ad_channel_name
            ,ad_event
            ,ad_time
            ,ad_touch_type
            ,ad_touch_time
            ,install_time
            ,appsflyer_id
            ,country_code
            ,network_account_id
            ,adset_id
            ,ad_type
    FROM sahm_ads.mv_ads_sa_crm_ad_channel_member_data_di_history
    where init_date<date(date_sub(current_date(),1))
    union all
    SELECT   member_id
            ,init_date
            ,market
            ,provider
            ,ad_campaign
            ,ad_campaign_id
            ,ad_partner
            ,ad_agency
            ,ad_channel_name
            ,ad_event
            ,ad_time
            ,ad_touch_type
            ,ad_touch_time
            ,install_time
            ,appsflyer_id       AS appsflyer_id
            ,country_code       AS country_code
            ,network_account_id AS network_account_id
            ,adset_id           AS adset_id
            ,ad_type
    FROM sahm_ads.mv_ads_sa_crm_ad_channel_member_data_di
    where init_date>=date(date_sub(current_date(),1))
) t;
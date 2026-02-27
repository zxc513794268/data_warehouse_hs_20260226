drop table IF  EXISTS `sahm_ads`.`ads_sa_crm_ad_channel_member_data_di`;
CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_crm_ad_channel_member_data_di` (
     `member_id`       BIGINT       COMMENT  '用户id'
    ,`ad_time`         datetime     COMMENT  '广告触发时间（对应上游eventtime）'
    ,`ad_event`        tinyint      COMMENT  '广告事件：1注册，2开户，3注册未开户回流（沙特无），4入金'
    ,`provider`        tinyint      COMMENT  '广告来源:2-AppsFlyer'
    ,`market`          VARCHAR(20)  COMMENT  '市场(当前仅开户分市场):P-美股，SA-沙股，K-港股，无市场为null'
    ,`ad_campaign`     VARCHAR(300) COMMENT  '广告系列活动（对应上游campaign）'
    ,`ad_campaign_id`  VARCHAR(300) COMMENT  '广告系列活动ID（对应上游campaignid）'
    ,`ad_partner`      VARCHAR(300) COMMENT  '广告父位（对应上游mediasource）'
    ,`ad_agency`       VARCHAR(300) COMMENT  '广告代理商（对应上游partner）'
    ,`ad_channel_name` VARCHAR(300) COMMENT  '广告渠道名（对应上游Channel）'
    ,`ad_touch_type`   VARCHAR(300) COMMENT  '可能出现的值包括click（点击）、impression（展示）、pre-installed（预装）'
    ,`ad_touch_time`   datetime     COMMENT  'AF记录到的广告互动时间'
    ,`install_time`    datetime     COMMENT  '激活后首次打开应用的时间'
    ,`ad_type`         tinyint      COMMENT  '数据来源:1-实时,2-离线'
    ,`source_table`    VARCHAR(200) COMMENT  '来源表'
    ,`created_time`    datetime     COMMENT  '创建时间'
    ,appsflyer_id varchar(200) COMMENT  '广告原始id'
    ,country_code  varchar(20) COMMENT  '广告国家码'
    ,network_account_id varchar(100) COMMENT  '广告账户ID'
    ,adset_id varchar(100) COMMENT  '广告组ID'
)ENGINE=OLAP
DUPLICATE KEY(`member_id`,`ad_time`,`init_date`)
DISTRIBUTED BY HASH(init_date) BUCKETS 8
PROPERTIES(
     "replication_num" = "3"
     , "in_memory" = "false"
     , "storage_format" = "DEFAULT"
     ,"enable_persistent_index" = "true"
     , "compression" = "LZ4"
);
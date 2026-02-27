CREATE EXTERNAL TABLE if not exists `sahm_ads`.`ads_sa_crm_ad_channel_member_data_di`(
     `provider`           INT       COMMENT  '广告来源:2-AppsFlyer'
    ,`init_date`          STRING    COMMENT  '日期'
    ,`member_id`          STRING    COMMENT  '用户id'
    ,`market`             STRING    COMMENT  '市场(当前仅开户分市场):P-美股，SA-沙股，K-港股，无市场为null'
    ,`ad_campaign`        STRING    COMMENT  '广告系列活动（对应上游campaign）'
    ,`ad_campaign_id`     STRING    COMMENT  '广告系列活动ID（对应上游campaignid）'
    ,`ad_partner`         STRING    COMMENT  '广告父位（对应上游mediasource）'
    ,`ad_agency`          STRING    COMMENT  '广告代理商（对应上游partner）'
    ,`ad_channel_name`    STRING    COMMENT  '广告渠道名（对应上游Channel）'
    ,`ad_event`           STRING    COMMENT  '广告事件：1注册，2开户，3注册未开户回流（沙特无），4入金'
    ,`ad_time`            STRING    COMMENT  '广告触发时间（对应上游eventtime）'
    ,`ad_touch_type`      STRING    COMMENT  '可能出现的值包括click（点击）、impression（展示）、pre-installed（预装）'
    ,`ad_touch_time`      STRING    COMMENT  'AF记录到的广告互动时间'
    ,`install_time`       STRING    COMMENT  '激活后首次打开应用的时间'
    ,`appsflyer_id`       STRING    COMMENT  '广告原始id'
    ,`country_code`       STRING    COMMENT  '广告国家码'
    ,`network_account_id` STRING    COMMENT  '广告账户ID'
    ,`adset_id`           STRING    COMMENT  '广告组ID'
    ,`source_table`       STRING    COMMENT  '来源表'
    ,`created_by`         STRING    COMMENT  '创建人'
    ,`updated_by`         STRING    COMMENT  '更新人'
    ,`created_time`       timestamp COMMENT  '创建时间'
    ,`updated_time`       timestamp COMMENT  '更新时间'
)
COMMENT '沙特AppsFlyer广告数据'
PARTITIONED BY (
`ds` STRING)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
CREATE EXTERNAL TABLE IF NOT EXISTS sahm_ads.ads_sa_data_member_appsflyer_di(
     `init_date`         STRING         COMMENT  '数据日期(也是事件日期)'
    ,`appsflyer_id`      STRING         COMMENT  'appsflyerID'
    ,`member_id`         STRING         COMMENT  '用户ID:激活事件为空'
    ,`is_new_user`       INT            COMMENT  '是否新户(是否当日注册用户):1-是/0-否'
    ,`ad_event`          STRING         COMMENT  '事件类型:0-激活，1-注册，2-首开户，4-首入资，41-入资,5-交易'
    ,`channel_id`        STRING         COMMENT  '渠道id'
    ,`ad_partner`		 STRING         COMMENT  'media_source'
    ,`ad_campaign`		 STRING         COMMENT  'campaign'
    ,`ad_agency`		 STRING         COMMENT  'partner'
    ,`ad_campaign_id`     STRING         COMMENT  'campaign_id'
    ,`ad_time`           STRING         COMMENT  '事件时间'
    ,`ad_balance`        decimal(32,9)  COMMENT  '事件金额(USD)'
    ,`created_by`        STRING         COMMENT  '创建人'
    ,`updated_by`        STRING         COMMENT  '更新人'
    ,`created_time`      TIMESTAMP      COMMENT  '创建时间'
    ,`updated_time`      TIMESTAMP      COMMENT  '更新时间'
    ,`network_account_id` string COMMENT '网络账号ID：广告主在广告平台的账号ID（用于关联后台数据）'
    ,`country_code` string COMMENT 'ISO 3166 (alpha-2)中的国家代码，如US、CN'
    ,`adset_id` string COMMENT '广告组ID'
)
COMMENT 'sahm Data展业报表--AF广告数据'
PARTITIONED BY ( `ds` string)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
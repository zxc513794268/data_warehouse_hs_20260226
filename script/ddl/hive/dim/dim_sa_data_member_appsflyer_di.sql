DROP TABLE IF EXISTS sahm_dim.dim_sa_data_member_appsflyer_di;

CREATE EXTERNAL TABLE IF NOT EXISTS sahm_dim.dim_sa_data_member_appsflyer_di(
    `unique_id`       STRING         COMMENT  '唯一id'
    ,`init_date`         STRING         COMMENT  '数据日期(也是事件日期)'
    ,`appsflyer_id`     STRING         COMMENT  'appsflyer_id'
    ,`event_name`         STRING         COMMENT  '事件名称'
    ,`event_value`         STRING         COMMENT  '事件内容'
    ,`channel_id`       STRING         COMMENT  '渠道id'
    ,`ad_partner`   STRING         COMMENT  'media_source'
    ,`ad_campaign`   STRING         COMMENT  'campaign'
    ,`ad_campaign_id`     STRING         COMMENT  'campaign_id'
    ,`ad_agency`   STRING         COMMENT  'partner'
    ,`ad_time`           STRING         COMMENT  '事件发生时间event_time'
    ,`ad_balance`        decimal(32,9)  COMMENT  '事件金额event_revenue_usd'
    ,`priority_rank`      STRING      COMMENT  '用于开窗排序,无实际意义'
    ,`priority`      STRING      COMMENT  '渠道号优先级'
    ,`created_time`      TIMESTAMP      COMMENT  '创建时间'
    ,`updated_time`      TIMESTAMP      COMMENT  '更新时间'
    ,`network_account_id` string COMMENT '网络账号ID：广告主在广告平台的账号ID（用于关联后台数据）'
    ,`country_code` string COMMENT 'ISO 3166 (alpha-2)中的国家代码，如US、CN'
    ,`adset_id` string COMMENT '广告组ID'
)
    COMMENT 'sahm Data展业报表--AF广告数据'
    PARTITIONED BY (
        `ds` string COMMENT '报表日期')
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
    OUTPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
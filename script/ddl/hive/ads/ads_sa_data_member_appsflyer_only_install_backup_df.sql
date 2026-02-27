CREATE EXTERNAL TABLE IF NOT EXISTS sahm_ads.ads_sa_data_member_appsflyer_only_install_backup_df(
     `init_date`         STRING         COMMENT  '数据日期(也是事件日期)'
    ,`appsflyer_id`      STRING         COMMENT  'appsflyerID'
    ,`member_id`         STRING         COMMENT  '用户ID,激活事件为空'
    ,`channel_id`        STRING         COMMENT  '渠道id'
    ,`ad_partner`        STRING         COMMENT  'media_source'
    ,`ad_campaign`       STRING         COMMENT  'campaign'
    ,`ad_agency`         STRING         COMMENT  'partner'
    ,`ad_campaign_id`    STRING         COMMENT  'campaign_id'
    ,`install_time`      STRING         COMMENT  '事件时间'
    ,`created_by`        STRING         COMMENT  '创建人'
    ,`updated_by`        STRING         COMMENT  '更新人'
    ,`created_time`      TIMESTAMP      COMMENT  '创建时间'
    ,`updated_time`      TIMESTAMP      COMMENT  '更新时间'
    ,`ext1` string COMMENT "预留字段1"
    ,`ext2` string COMMENT "预留字段2"
    ,`ext3` string COMMENT "预留字段3"
    ,`ext4` string COMMENT "预留字段4"
)
COMMENT 'sahm Data展业报表--AF广告数据的所有终端激活情况的备份表'
ROW FORMAT SERDE
    'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'

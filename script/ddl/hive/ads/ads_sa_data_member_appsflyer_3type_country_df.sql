CREATE EXTERNAL TABLE IF NOT EXISTS sahm_ads.ads_sa_data_member_appsflyer_3type_country_df (
    `member_id`         STRING         COMMENT  '用户ID,仅AF注册开户入资事件对应人群'
    ,`reg_country_code` string COMMENT '注册国家码'
    ,`open_country_code` string COMMENT '开户国家码'
    ,`deposit_country_code` string COMMENT '入资国家码'
    ,`created_by`        STRING         COMMENT  '创建人'
    ,`updated_by`        STRING         COMMENT  '更新人'
    ,`created_time`      TIMESTAMP      COMMENT  '创建时间'
    ,`updated_time`      TIMESTAMP      COMMENT  '更新时间'
)
COMMENT 'sahm Data展业报表--AF广告数据注册开户入资人群的注册、开户、入资国家码表'
ROW FORMAT SERDE
    'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
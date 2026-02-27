CREATE EXTERNAL TABLE sahm_ads.ads_sa_crm_client_asset_jour_di(
    member_id string COMMENT '用户ID',
    trade_date string COMMENT '交易日期',
    business_type int COMMENT '业务类型：1、2、3...12等',
    actual_balance_usd decimal(32,9) COMMENT '实际发生金额USD',
    actual_balance_sar decimal(32,9) COMMENT '实际发生金额SAR',
    created_time string COMMENT '创建时间',
    updated_time string COMMENT '更新时间'
)
COMMENT '用户出入资汇总表'
PARTITIONED BY (
  ds string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
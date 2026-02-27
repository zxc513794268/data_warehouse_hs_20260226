CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_client_huoke_loss_di(
    init_date string COMMENT '日期',
    day_loss_cnt int COMMENT '每日流失人数',
    day_loss_amount decimal(32,9) COMMENT '每日流失出资金额USD',
    month_loss_cnt int COMMENT '每月流失人数',
    month_loss_amount decimal(32,9) COMMENT '每月流失出资金额USD',
    add_day_loss_cnt int COMMENT '每日新增流失人数',
    add_day_loss_amount decimal(32,9) COMMENT '每日新增流失出资金额USD',
    add_month_loss_cnt int COMMENT '每月新增流失人数',
    add_month_loss_amount decimal(32,9) COMMENT '每月新增流失出资金额USD',
    created_time string COMMENT '创建时间',
    updated_time string COMMENT '更新时间'
)
COMMENT '流失数据'
PARTITIONED BY (
  ds string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
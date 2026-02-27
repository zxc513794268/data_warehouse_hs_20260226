CREATE EXTERNAL TABLE sahm_dim.dim_sa_pub_trade_date_new_df(
  trade_date string COMMENT '交易日',
  hk_trade_status string COMMENT '交易日状态-HK',
  hk_settle_status string COMMENT '清算日状态-HK',
  us_trade_status string COMMENT '交易日状态-US',
  us_settle_status string COMMENT '清算日状态-US',
  sa_trade_status string COMMENT '交易日状态-SA',
  sa_settle_status string COMMENT '清算日状态-SA',
  fund_trade_status string COMMENT '交易日状态-FUND',
  weeknum string COMMENT '日期对应星期',
  week_st_date string COMMENT '周开始日期',
  week_ed_date string COMMENT '周结束日期',
  month_st_date string COMMENT '月开始日期',
  month_ed_date string COMMENT '月结束日期',
  created_time string COMMENT '创建时间',
  updated_time string COMMENT '更新时间')
COMMENT '交易日历表'
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  'oss://sahm-hs-onedata-prod/batch/sahm_dim/dim_sa_pub_trade_date_new_df'
;
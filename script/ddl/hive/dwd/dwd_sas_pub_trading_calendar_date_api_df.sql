CREATE EXTERNAL TABLE sahm_dwd.dwd_sas_pub_trading_calendar_date_api_df(
  natural_date int COMMENT '日期',
  trading_calendar_type int COMMENT '日历类型',
  trading_day int COMMENT '是否为交易日',
  early_close_day int COMMENT '是否半日市',
  settlement_day int COMMENT '是否交收日',
  cleared int COMMENT '是否已清算完成',
  create_by string COMMENT '创建人',
  update_by string COMMENT '更新人',
  create_time string COMMENT '创建时间',
  update_time string COMMENT '更新时间',
  load_time string COMMENT '加载时间',
  source_sys_ident string COMMENT '源系统简称',
  source_inst string COMMENT '源系统名称',
  source_eng_tab_name string COMMENT '源系统表名')
COMMENT '交易日历-日期'
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-feature/batch/sahm_dwd/dwd_sa_pub_trading_calendar_date_api_df'
;
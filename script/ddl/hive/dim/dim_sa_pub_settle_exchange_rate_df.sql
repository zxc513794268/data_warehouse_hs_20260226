CREATE
EXTERNAL TABLE `sahm_dim.dim_sa_pub_settle_exchange_rate_df`(
  `id` bigint COMMENT 'ID',
  `origin_currency` string COMMENT '源币种',
  `dest_currency` string COMMENT '目标币种',
  `balance_log_date` string COMMENT '数据日期',
  `from_source_id` INT COMMENT '来源ID',
  `exchange_rate_type` INT COMMENT '汇率类型',
  `origin_money_type` INT COMMENT '源币种',
  `dest_money_type` INT COMMENT '目标币种',
  `rate` DECIMAL(22,8) COMMENT '汇率',
  `calculate_method` INT COMMENT '计算方式{0:乘以\; 1:除以}',
  `begin_date` string COMMENT '开始日期',
  `end_date` string COMMENT '结束日期',
  `data_status` INT COMMENT '数据状态',
  `create_time` string COMMENT '创建时间',
  `update_time` string COMMENT '修改时间')
COMMENT '清算后汇率备份表'
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-feature/batch/sahm_dim/dim_sa_pub_settle_exchange_rate_df'
TBLPROPERTIES (
  'bucketing_version'='2',
  'last_modified_by'='hadoop',
  'last_modified_time'='1686626044',
  'transient_lastDdlTime'='1686626044')

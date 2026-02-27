CREATE EXTERNAL TABLE `ads_sa_settlement_interest_summary_inf_qi`(
  `init_date` string COMMENT '分区日期',
  `statement_date` string COMMENT '结单日期',
  `capital_account` string COMMENT '资金号',
  `member_id` string COMMENT '用户ID',
  `client_id` string COMMENT '客户号',
  `statement_type` string COMMENT '结单类型',
  `ccy` string COMMENT '币种',
  `day_margin_interest_expense` decimal(32,9) COMMENT ' 当日融资利息支出',
  `day_short_selling_interest_expense` decimal(32,9) COMMENT '当日沽空利息支出',
  `accumulated_margin_interest_expense` string COMMENT '融资利息支出',
  `accumulated_short_selling_interest_expense` decimal(32,9) COMMENT '沽空利息支出',
  `interest_income` decimal(32,9) COMMENT '利息收入',
  `accumulated_interest_of_this_month` decimal(32,9) COMMENT '本月累计利息',
  `deposit_rate` decimal(32,9) COMMENT '存款利率',
  `loan_rate_below_margin` decimal(32,9) COMMENT '融资利率（于可抵押市值内）',
  `loan_rate_below_market` decimal(32,9) COMMENT '融资利率(于市值内)',
  `loan_rate_above_market` decimal(32,9) COMMENT '融资利率(于市值外)',
  `created_by` string COMMENT '创建人',
  `updated_by` string COMMENT '更新人',
  `created_time` string COMMENT '创建时间',
  `updated_time` string COMMENT '更新时间')
COMMENT '统一结单利率'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_settlement_interest_summary_inf_qi'
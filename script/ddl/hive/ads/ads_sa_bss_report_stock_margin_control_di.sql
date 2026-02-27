CREATE EXTERNAL TABLE temp.`ads_sa_bss_report_stock_margin_control_di`(
  `init_date` string COMMENT '报表日期',
  `trade_date` string COMMENT '报表日期',
  `stock_account` bigint COMMENT '股票账号',
  `member_id` bigint COMMENT '用户id',
  `client_id` bigint COMMENT '客户id',
  `stock_code` string COMMENT '股票代码',
  `stock_name_en` string COMMENT '股票英文名称',
  `delivery_quantity` decimal(32,9) COMMENT '这里为合约乘数',
  `settle_t2_share` decimal(32,9) COMMENT '上上个交易日账面数量',
  `settle_t1_share` decimal(32,9) COMMENT '上个交易日账面数量',
  `current_quantity` decimal(32,9) COMMENT '交易日账面数量',
  `exchange_type` string COMMENT '市场',
  `deri_stock_code` string COMMENT '期权对应的正股代码',
  `stock_type` int COMMENT '股票类型',
  `underlying_price` decimal(32,9) COMMENT '期权对应的正股收盘价',
  `exposure` string COMMENT '期权敞口',
  `money_type` string COMMENT '币种',
  `last_price` decimal(32,9) COMMENT '最新价',
  `market_value` decimal(32,9) COMMENT '市值',
  `option_type` string COMMENT '期权类型',
  `init_margin_amount` decimal(32,9) COMMENT '风险保证金',
  `keep_margin_amount` decimal(32,9) COMMENT '维持保证金',
  `short_sell_interest` decimal(32,9) COMMENT '单只股票的卖空罚息',
  `dividend_payable` decimal(32,9) COMMENT '单只股票沽空（权益）应付股息',
  `total_reduced_im` decimal(32,9) COMMENT '最优组合单腿保证金之和',
  `total_reduced_mm` decimal(32,9) COMMENT '最优组合单腿保证金之和',
  `position_status` int COMMENT '1:多. 2: 空')
COMMENT '风控股票相关表'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-uat/batch/temp/ads_sa_bss_report_stock_margin_control_di'
TBLPROPERTIES (
  'bucketing_version'='2',
  'transient_lastDdlTime'='1700122781')
;
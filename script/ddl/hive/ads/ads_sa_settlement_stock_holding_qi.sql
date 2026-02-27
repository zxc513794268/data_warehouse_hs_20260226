CREATE EXTERNAL TABLE `ads_sa_settlement_stock_holding_qi`(
 `init_date` string COMMENT '分区日期',
 `statement_date` string COMMENT '结单日期',
 `statement_type` string COMMENT '结单类型',
 `capital_account` string COMMENT '资金号',
 `exchange_type` string COMMENT '市场',
 `account_category` string COMMENT '账户类别{1：现金，2：MARGIN,3:Comp}',
 `member_id` string COMMENT '会员ID',
 `client_id` string COMMENT '恒生客户号',
 `stock_code` string COMMENT '股票代码',
 `stock_status` string COMMENT '股票状态（1.正常 2.停牌）',
 `stock_name` string COMMENT '股票名称',
 `stock_name_en` string COMMENT '股票英文名称',
 `stock_type` int COMMENT '股票类型{1:股票\;2:债券\;4:基金\;8:涡轮\;16:ETF\;32:期权\;64:信托\;}',
 `current_share` bigint COMMENT '当前持仓',
 `money_type` string COMMENT '币种',
 `last_price` decimal(32,9) COMMENT '收盘价，最新市价',
 `init_margin_ratio` decimal(32,9) COMMENT '融资保证金比例',
 `short_selling_margin_freeze_ratio` decimal(32,9) COMMENT '沽空保证金冻结比例',
 `short_selling_margin_freeze_amount` decimal(32,9) COMMENT '沽空保证金冻结金额',
 `init_short_margin_ratio` decimal(32,9) COMMENT '沽空保证金比例',
 `init_margin_amount` decimal(32,9) COMMENT '初始保证金',
 `short_interest_rate` decimal(32,9) COMMENT '融券利率',
 `market_value` decimal(32,9) COMMENT '市值',
 `marginable_value` decimal(32,9) COMMENT '可抵押价值',
 `summary_market_value_local` decimal(32,9) COMMENT '總額(总持仓市值)(本地货币)',
 `summary_margin_value_local` decimal(32,9) COMMENT '可抵押价值(总)(本地货币)',
 `created_by` string COMMENT '创建人',
 `updated_by` string COMMENT '更新人',
 `created_time` string COMMENT '创建时间',
 `updated_time` string COMMENT '更新时间',
 `item_type` int comment '项目类型：1-股票/2-债券/3-基金',
 `funds_account` bigint comment '基金账号'
  )
COMMENT '统一结单持仓表'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
CREATE EXTERNAL TABLE sahm_ads.ads_sa_statement_client_cashmovement_qi(
`init_date` string COMMENT '数据日期', 
`season_date` string COMMENT '季度日期', 
`statement_date` string COMMENT '结单日期', 
`trade_date` string COMMENT '交易日期', 
`settle_date` string COMMENT '结算日期', 
`settlement_type` string COMMENT '结算类型：1-日  2-月', 
`member_id` string COMMENT '用户号', 
`client_id` string COMMENT '客户号', 
`account_owner_id` string COMMENT '恒生号', 
`capital_account` string COMMENT '资金账号', 
`money_type` string COMMENT '币种', 
`exchange_type` string COMMENT '市场类型', 
`reference` string COMMENT '参考编号', 
`items` string COMMENT '项目', 
`entrust_side` string COMMENT '交易方向', 
`stock_code` string COMMENT '股票代码', 
`stock_name` string COMMENT '股票名称', 
`stock_name_en` string COMMENT '沙股中文名称', 
`stock_name_sa` string COMMENT '沙股英文名称', 
`total_quantity` decimal(32,9) COMMENT '数量', 
`average_price` decimal(32,9) COMMENT '均价', 
`debit_credit_amount` decimal(32,9) COMMENT '借贷', 
`begin_cash_balance` decimal(32,9) COMMENT '期初余额', 
`cash_balance` decimal(32,9) COMMENT '期末现金余额', 
`local_begin_cash_balance` decimal(32,9) COMMENT '等值期初结余', 
`local_cash_balance` decimal(32,9) COMMENT '等值结余', 
`created_by` string COMMENT '创建人', 
`updated_by` string COMMENT '更新人', 
`created_time` timestamp COMMENT '创建时间', 
`updated_time` timestamp COMMENT '更新时间',
`items_sa` string COMMENT '项目-沙文'
)
COMMENT '资金流水'
PARTITIONED BY ( 
  `ds` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
;

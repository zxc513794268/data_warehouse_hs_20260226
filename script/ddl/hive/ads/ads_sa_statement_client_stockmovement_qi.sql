CREATE EXTERNAL TABLE sahm_ads.ads_sa_statement_client_stockmovement_qi(
`init_date` string COMMENT '数据日期', 
`season_date` string COMMENT '季度日期', 
`statement_date` string COMMENT '结单日期', 
`trade_date` string COMMENT '交易日期', 
`settle_date` string COMMENT '结算日期', 
`member_id` string COMMENT '用户id', 
`client_id` string COMMENT '客户号', 
`account_owner_id` string COMMENT 'BSS客户号', 
`capital_account` string COMMENT '资金账号', 
`exchange_type` string COMMENT '市场类型', 
`money_type` string COMMENT '币种', 
`reference` string COMMENT '参考编号', 
`items` string COMMENT '项目', 
`stock_code` string COMMENT '股票代码', 
`stock_name_en` string COMMENT '股票英文名称', 
`stock_name_sa` string COMMENT '股票沙文名称', 
`biz_desc` string COMMENT '描述', 
`in_out_amount` decimal(32,9) COMMENT '发生变动的实际数量', 
`settlement_type` string COMMENT '结单类型 1-日 2-月', 
`created_by` string COMMENT '创建人', 
`updated_by` string COMMENT '更新人', 
`created_time` timestamp COMMENT '创建时间', 
`updated_time` timestamp COMMENT '更新时间',
`item_type` int comment '项目类型：1-股票/2-债券/3-基金',
`funds_account` string COMMENT '基金账号',
`items_sa` string COMMENT '项目-沙文'
)
COMMENT '证券流水'
PARTITIONED BY ( 
  `ds` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
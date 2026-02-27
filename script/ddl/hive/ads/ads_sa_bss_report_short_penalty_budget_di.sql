CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_short_penalty_budget_di`(
`report_date` string COMMENT '报表日期', 
`confirm_date` string COMMENT '罚息归本日期',
`client_id` bigint COMMENT '恒生号', 
`market` string COMMENT '市场',
`stock_code` string COMMENT '证券代码',
`money_type` string COMMENT '币种',  
`trade_date` string COMMENT '交易日期', 
`report_id`    string	comment'报表id',
`account_owner_id` bigint COMMENT '客户号', 
`account_asset_id` bigint COMMENT '账户资产id', 
`base_money_account_id` bigint COMMENT '资金号', 
`english_name` string COMMENT '英文名', 
`chinese_name` string COMMENT '中文名', 
`account_category` string COMMENT '账户类别', 
`org_type` string COMMENT '客户类别,1=个人；2=机构；3=自营', 
`asset_status` string COMMENT '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠', 
`auto_short_penalty` decimal(32,9) COMMENT '卖空自动计算罚息', 
`adjust_short_penalty` decimal(32,9) COMMENT '调整卖空罚息', 
`short_penalty` decimal(32,9) COMMENT '总卖空罚息', 
`fx_hk_rate` decimal(32,9) COMMENT '兑换港币汇率', 
`stock_id` int COMMENT '证券id', 
`stock_name` string COMMENT '证券名称', 
`stock_english_name` string COMMENT '证券英文名称', 
`last_price` decimal(32,9) COMMENT '价格', 
`short_rate` decimal(32,9) COMMENT '沽空利率', 
`holding_qty` decimal(32,9) COMMENT '证券数量', 
`penalty_calc_standard` decimal(32,9) COMMENT '罚息计费基准', 
`calc_standard` decimal(32,9) COMMENT '计费基准', 
`created_by` string COMMENT '创建人', 
`updated_by` string COMMENT '更新人', 
`created_time` timestamp COMMENT '创建时间', 
`updated_time` timestamp COMMENT '更新时间')
COMMENT '89号报表-预算卖空罚息流水'
PARTITIONED BY ( 
  `ds` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_short_penalty_budget_di';
  

CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_interest_income_summary_di`(
`init_date` string COMMENT '数据日期', 
`report_date` string COMMENT '月份', 
`trade_date` string COMMENT '交易日期', 
`value_date` string COMMENT '卖空罚息归本的生效日期', 
`confirm_date` string COMMENT '卖空罚息归本的日期', 
`transaction_code` string COMMENT '卖空罚息归本的流水号', 
`client_id` bigint COMMENT '恒生号', 
`account_owner_id` bigint COMMENT '客户号', 
`account_asset_id` bigint COMMENT '账户资产id', 
`base_money_account_id` bigint COMMENT '资金号', 
`english_name` string COMMENT '英文名', 
`chinese_name` string COMMENT '中文名', 
`account_category` string COMMENT '账户类别', 
`account_status` string COMMENT '客户状态', 
`org_type` string COMMENT '客户类别,1=个人；2=机构；3=自营', 
`market` string COMMENT '市场', 
`money_type` string COMMENT '币种', 
`dr_amount` decimal(32,9) COMMENT '减钱(<0)', 
`cr_amount` decimal(32,9) COMMENT '加钱(>0)', 
`narrative` string COMMENT '备注', 
`transfer_biz_type` int COMMENT '业务标识', 
`biz_code` string COMMENT '业务标识编号', 
`occur_time` timestamp COMMENT '发生时间', 
`target_market_ccy` string COMMENT '目标币种', 
`target_market_ccy_rate` decimal(32,9) COMMENT '目标币种汇率', 
`created_by` string COMMENT '创建人', 
`updated_by` string COMMENT '更新人', 
`created_time` timestamp COMMENT '创建时间', 
`updated_time` timestamp COMMENT '更新时间')
COMMENT '13/88-号报表-卖空罚息流水'
PARTITIONED BY ( 
  `ds` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-uat/batch/tickrs_sahm/ads_sa_bss_report_interest_income_summary_di';
  
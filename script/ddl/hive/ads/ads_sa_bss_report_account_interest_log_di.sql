CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_account_interest_log_di`(
  `report_uuid` string COMMENT '唯一标识regexp_replace(reflect("java.util.UUID", "randomUUID"), "-", "")', 
  `report_date` string COMMENT '报表日期', 
  `trade_date` string COMMENT '交易日期', 
  `client_id` bigint COMMENT '恒生号', 
  `account_owner_id` bigint COMMENT '客户号', 
  `account_asset_id` bigint COMMENT '账户资产id', 
  `base_money_account_id` bigint COMMENT '资金号', 
  `english_name` string COMMENT '英文名', 
  `chinese_name` string COMMENT '中文名', 
  `account_category` string COMMENT '账户类别', 
  `org_type` string COMMENT '客户类别,1=个人；2=机构；3=自营', 
  `asset_status` string COMMENT '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠', 
  `market` string COMMENT '市场', 
  `money_type` string COMMENT '币种', 
  `debit_start_date` string COMMENT '欠款开始日期', 
  `debit_end_date` string COMMENT '欠款结束日期', 
  `period` string COMMENT '欠款区间', 
  `debit_days` int COMMENT '欠款天数', 
  `principal_amount` decimal(32,9) COMMENT '欠款金额', 
  `interest_rate` decimal(32,9) COMMENT '罚息利率', 
  `interest_amount` decimal(32,9) COMMENT '期间罚息金额', 
  `total_overdue_interest` decimal(32,9) COMMENT '总罚息', 
  `created_by` string COMMENT '创建人', 
  `updated_by` string COMMENT '更新人', 
  `created_time` timestamp COMMENT '创建时间', 
  `updated_time` timestamp COMMENT '更新时间')
COMMENT '27号报表-记录每月罚息归本用户客户利息归本'
PARTITIONED BY ( 
  `ds` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_account_interest_log_di'



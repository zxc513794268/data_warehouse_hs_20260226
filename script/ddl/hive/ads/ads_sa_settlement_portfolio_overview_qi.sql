CREATE EXTERNAL TABLE `sahm_ads`.`ads_sa_settlement_portfolio_overview_qi`(
  `init_date` string COMMENT '分区日期',
  `statement_date` string COMMENT '结单日期',
  `member_id` string COMMENT '用户ID',
  `hs_no` string COMMENT '华盛号(sahm_id)',
  `account_owner_id` string COMMENT '恒生号',
  `client_id` string COMMENT '恒生客户号',
  `capital_account` string COMMENT '资金号(非资金号粒度汇总时为空值)',
  `statement_type` string COMMENT '结单类型',
  `script_no` string COMMENT '汇总类型序号',
  `script_type` string COMMENT '汇总类型名称',
  `script_type_sa` string COMMENT '汇总类型名称-阿语',
  `money_type` string COMMENT '币种(无币种要求则为空值)',
  `exchange_rate` decimal(32,9) COMMENT '换汇账面汇率',
  `original_amount` decimal(32,9) COMMENT '原币种金额',
  `total_dest_equivalent` decimal(32,9) COMMENT '换汇币种总金额',
  `previous_total_dest_equivalent` decimal(32,9) COMMENT '上一个季度换汇币种金额',
  `rate_issue` int COMMENT '汇率获取情况：0-正常,1-最新季度汇率异常,2-上一季度汇率异常',
  `created_by` string COMMENT '创建人',
  `updated_by` string COMMENT '更新人',
  `created_time` string COMMENT '创建时间',
  `updated_time` string COMMENT '更新时间'
 )
COMMENT '统一结单客户资产概况'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
;
CREATE EXTERNAL TABLE `sahm_ads`.`ads_sa_crm_cps_user_data_di`(
  `init_date` string COMMENT '数据日期',
  `member_id` string COMMENT '用户ID',
  `hs_no` string COMMENT '华盛号',
  `client_id` string COMMENT '恒生号',
  `name` string COMMENT '姓名',
  `phone_number` string COMMENT '手机号',
  `owner_status` string COMMENT '客户状态:0-注销(如已开户则是销户)，1-有效',
  `owner_close_date` string COMMENT '客户注销日期(如已开户则是销户日期):yyyy-MM-dd',
  `reg_date` string COMMENT '注册日期',
  `reg_time` string COMMENT '注册时间',
  `reg_attribution_channel` string COMMENT '注册归因渠道号',
  `open_date` string COMMENT '开户日期',
  `open_time` string COMMENT '开户时间',
  `open_attribution_channel` string COMMENT '开户归因渠道号',
  `open_status` tinyint COMMENT '开户状态(1-是，0-否)',
  `assets_in_date` string COMMENT '首入资日期',
  `assets_in_time` string COMMENT '首入资时间',
  `deposit_attribution_channel` string COMMENT '入金归因渠道号',
  `deposit_status` tinyint COMMENT '首入金状态(1-是，0-否)',
  `first_trade_time` string COMMENT '首交易时间',
  `first_sa_trade_time` string COMMENT '沙股首交易时间',
  `first_us_trade_time` string COMMENT '美股首交易时间',
  `attribution_channel` string COMMENT '归因渠道号',
  `net_balance_total` decimal(32,9) COMMENT '总净资产(沙元)',
  `net_balance_total_usd` decimal(32,9) COMMENT '总净资产(美元)',
  `update_date` string COMMENT '归因节点更新日期(注册、开户、入金以及最新归因)',
  `created_by` string COMMENT '创建人',
  `updated_by` string COMMENT '更新人',
  `created_time` timestamp COMMENT '创建时间',
  `updated_time` timestamp COMMENT '更新时间'
)COMMENT 'CPS渠道推广用户数据日全量表'
PARTITIONED BY ( `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
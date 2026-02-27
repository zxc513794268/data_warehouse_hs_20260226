CREATE EXTERNAL TABLE `ads_sa_data_client_channel_detail_huoke_di`(
  `init_date` string COMMENT '数据日期',   `member_id` string COMMENT '客户号',   `is_reg` bigint COMMENT '是否注册',   `is_first_reg` bigint COMMENT '是否首次注册',   `is_open` bigint COMMENT '是否开户',   `is_first_open` bigint COMMENT '是否首次开户',   `is_sa_open` bigint COMMENT '是否沙股开户',   `is_sa_first_open` bigint COMMENT '当日是否沙股首次开户',
  `is_us_open` bigint COMMENT '是否美股开户',
  `is_us_first_open` bigint COMMENT '当日是否美股首次开户',
  `is_assets` bigint COMMENT '是否入资产',
  `is_us_assets` bigint COMMENT '是否美股入资产',
  `is_sa_assets` bigint COMMENT '是否沙股入资产',
  `is_first_assets` bigint COMMENT '当日是否首次入资产',
  `is_sa_first_assets` bigint COMMENT '当日是否沙股首次入资产',
  `is_us_first_assets` bigint COMMENT '当日是否美股首次入资产',
  `assets_balance` decimal(32,9) COMMENT '入资产金额',
  `us_assets_balance` decimal(32,9) COMMENT '美股入资产金额',
  `sa_assets_balance` decimal(32,9) COMMENT '沙股入资产金额',
  `first_assets_balance` decimal(32,9) COMMENT '当日首次入资产金额',
  `us_first_assets_balance` decimal(32,9) COMMENT '当日美股首次入资产金额',
  `sa_first_assets_balance` decimal(32,9) COMMENT '当日沙股首次入资产金额',
  `is_deposit` bigint COMMENT '是否入金',
  `is_us_deposit` bigint COMMENT '是否美股入金',
  `is_sa_deposit` bigint COMMENT '是否沙股入金',
  `is_first_deposit` bigint COMMENT '当日是否首次入金',
  `is_sa_first_deposit` bigint COMMENT '当日是否沙股首次入金',
  `is_us_first_deposit` bigint COMMENT '当日是否美股首次入金',
  `deposit_balance` decimal(32,9) COMMENT '入金金额',
  `us_deposit_balance` decimal(32,9) COMMENT '美股入金金额',
  `sa_deposit_balance` decimal(32,9) COMMENT '沙股入金金额',
  `first_deposit_balance` decimal(32,9) COMMENT '当日首次入金金额',
  `us_first_deposit_balance` decimal(32,9) COMMENT '当日美股首次入金金额',
  `sa_first_deposit_balance` decimal(32,9) COMMENT '当日沙股首次入金金额',
  `is_trans` bigint COMMENT '是否转股',
  `is_us_trans` bigint COMMENT '是否美股转股',
  `is_sa_trans` bigint COMMENT '是否沙股转股',
  `is_first_trans` bigint COMMENT '当日是否首转股',
  `is_us_first_trans` bigint COMMENT '当日是否美股首转股',
  `is_sa_first_trans` bigint COMMENT '当日是否沙股首转股',
  `trans_balance` decimal(32,9) COMMENT '转股金额',
  `us_trans_balance` decimal(32,9) COMMENT '美股转股金额',
  `sa_trans_balance` decimal(32,9) COMMENT '沙股转股金额',
  `first_trans_balance` decimal(32,9) COMMENT '首次转股金额',
  `us_first_trans_balance` decimal(32,9) COMMENT '美股首次转股金额',
  `sa_first_trans_balance` decimal(32,9) COMMENT '沙股首次转股金额',
  `is_trade` bigint COMMENT '当日是否交易',
  `is_us_trade` bigint COMMENT '当日是否美股交易',
  `is_sa_trade` bigint COMMENT '当日是否沙股交易',
  `is_first_trade` bigint COMMENT '当日是否首交易',
  `is_us_first_trade` bigint COMMENT '当日是否美股首交易',
  `is_sa_first_trade` bigint COMMENT '当日是否沙股首交易',
  `trade_balance` decimal(32,9) COMMENT '交易金额',
  `us_trade_balance` decimal(32,9) COMMENT '美股交易金额',
  `sa_trade_balance` decimal(32,9) COMMENT '沙股交易金额',
  `first_trade_balance` decimal(32,9) COMMENT '首交易金额',
  `us_first_trade_balance` decimal(32,9) COMMENT '美股首交易金额',
  `sa_first_trade_balance` decimal(32,9) COMMENT '沙股首交易金额',
  `is_pi` bigint COMMENT '专业投资者',
  `created_by` string COMMENT '创建人',
  `updated_by` string COMMENT '更新人',
  `created_time` timestamp COMMENT '创建时间',
  `updated_time` timestamp COMMENT '更新时间')
COMMENT '渠道获客明细表'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_client_channel_detail_huoke_di'

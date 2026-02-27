CREATE EXTERNAL TABLE `sahm_ads`.`ads_sa_crm_cps_settlement_commission_di`(
  `init_date` string COMMENT '数据日期',
  `member_id` string COMMENT '用户ID',
  `account_owner_id` string COMMENT '客户账户',
  `asset_account_id` string COMMENT '客户资金账户',
  `order_id`    bigint COMMENT '订单id',
  `combination_id` string COMMENT '排序id:init_date(int)+资金账号+订单id+security_id',
  `sequence_no_list` string COMMENT '流水号(格式：xx@xx@xx)',
  `entrust_bs` int COMMENT '买卖方向:1-buy买，2-sell卖',
  `settle_time` string COMMENT '最近一次交收日期',
  `trade_date` string COMMENT '交易日期',
  `trade_time` string COMMENT '订单成交时间',
  `exchange_type` string COMMENT '市场:SA-沙股，P-美股，K-港股（当前有沙股和美股）',
  `money_type`  string COMMENT '币种：SAR/USD',
  `stock_type` string COMMENT '股票类型',
  `stock_code` string COMMENT '股票代码',
  `security_id` string COMMENT '股票ID',
  `stock_name` string COMMENT '股票名称',
  `settle_status` int COMMENT '交收状态：1-交收结束，2-交收进行中,-99删除',
  `trade_amount` decimal(32,9) COMMENT '成交金额(不含费用)',
  `trade_net_amount` decimal(32,9) COMMENT '成交金额(含费用,即交收金额)',
  `trade_quantity` decimal(32,9) COMMENT '成交数量',
  `settle_quantity` decimal(32,9) COMMENT '已交收数量',
  `settle_type` int COMMENT '交收类型:1-all settled全部交收,2-Partially settled部分交收,3-unsettled待交收,-99删除',
  `commission_rate` decimal(32,9) COMMENT '佣金比例',
  `commission` decimal(32,9) COMMENT '佣金',
  `commission_exchange` decimal(32,9) COMMENT '换汇SAR的佣金',
  `exchange_rate` decimal(32,9) COMMENT '换汇SAR账面汇率',
  `fare1` decimal(32,9) COMMENT '印花税(沙特:CMA Fee)',
  `fare2` decimal(32,9) COMMENT '交易费(沙特:Exchange Fee)',
  `fare3` decimal(32,9) COMMENT '交易征费(沙特:Settlement Fee)',
  `fare4` decimal(32,9) COMMENT '待用1(沙特:SafeKeeping Fee)',
  `fare5` decimal(32,9) COMMENT '待用2(沙特:Clearing Fee)',
  `fare6` decimal(32,9) COMMENT '待用3',
  `fare7` decimal(32,9) COMMENT '待用4',
  `fare8` decimal(32,9) COMMENT '待用5',
  `fare9` decimal(32,9) COMMENT '',
  `farex` decimal(32,9) COMMENT '结算费(沙特:VAT)',
  `farey` decimal(32,9) COMMENT '',
  `created_by` string COMMENT '创建人',
  `updated_by` string COMMENT '更新人',
  `created_time` timestamp COMMENT '创建时间',
  `updated_time` timestamp COMMENT '更新时间'
)COMMENT 'CPS用户交易订单交收表'
PARTITIONED BY ( `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ads/ads_sa_crm_cps_settlement_commission_di'
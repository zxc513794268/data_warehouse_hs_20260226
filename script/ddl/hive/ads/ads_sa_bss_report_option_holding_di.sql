CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_option_holding_di`(
  `report_uuid` string COMMENT '唯一标识regexp_replace(reflect("java.util.UUID", "randomUUID"), "-", "")', 
  `report_date` string COMMENT '报表日期(营业日)yyyy-MM-dd',
  `market` string COMMENT '市场',
  `stock_code` string COMMENT '证券代码',
  `market_price` decimal(32,9) COMMENT '收盘价',
  `client_id` string COMMENT '客户号',
  `fund_account` string COMMENT '资金账号',
  `client_name` string COMMENT '客户姓名',
  `account_status` int COMMENT '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠',
  `nationality` string COMMENT '国籍',
  `money_account_category` string COMMENT '账户类别CASH\MARGIN\Comprehensive',
  `money_type` string COMMENT '币种',
  `position_status` string COMMENT '证券多空状态 当position状态=1：做多 当position状态=2.为做空',
  `holding` decimal(32,9) COMMENT '已交收数量（区分做多和沽空，沽空为负数）',
  `underdue` decimal(32,9) COMMENT '未交收数量 （区分做多和沽空，沽空为负数）',
  `net_holding` decimal(32,9) COMMENT '当前数量（账面数量）',
  `current_quantity` decimal(32,9) COMMENT '期权持仓数量',
  `unavailability` decimal(32,9) COMMENT '不可用数量',
  `available` decimal(32,9) COMMENT '可用数量',
  `notional_amount` decimal(32,9) COMMENT '名义金额',
  `net_market_value` decimal(32,9) COMMENT '账面市值',
  `custodian` string COMMENT '托管商',
  `sub_custodian` string COMMENT '子仓',
  `trade_platform` string COMMENT '交易平台',
  `wht_rate` decimal(32,9) COMMENT '预扣税优惠税率 （%）',
  `custodian_account_number` string COMMENT '托管商账户',
  `init_margin` decimal(32,9) COMMENT '期权保证金',
  `average_cost` decimal(32,9) COMMENT '合约成本',
  `mtm_profit` decimal(32,9) COMMENT '浮动盈亏',
  `created_by` string COMMENT '创建人',
  `updated_by` string COMMENT '更新人',
  `created_time` timestamp COMMENT '创建时间', 
  `updated_time` timestamp COMMENT '更新时间'
)
COMMENT '92号报表-期权持仓'
PARTITIONED BY ( 
  `ds` string)
ROW FORMAT SERDE 
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_option_holding_di'
;



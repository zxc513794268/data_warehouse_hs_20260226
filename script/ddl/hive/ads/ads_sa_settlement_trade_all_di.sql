DROP TABLE IF EXISTS sahm_ads.ads_sa_settlement_trade_all_di;
CREATE EXTERNAL TABLE `ads_sa_settlement_trade_all_di`(
  `member_id` bigint COMMENT '会员id',
  `fund_account` bigint COMMENT '资金账户 (base_money_account的id)',
  `statement_date` string COMMENT '结单日期',
  `init_date` string COMMENT '日期',
  `client_id` string COMMENT '客户账户',
  `account_owner_id` string COMMENT '客户账户id',
  `statement_type` string COMMENT '报告类型',
  `data_type` tinyint COMMENT '数据类别[1: 交易摘要, 2: 交易已结算, 3: 交易待结算]',
  `sequence_no` bigint COMMENT '流水号 (trade_view的id)',
  `stock_code` string COMMENT '股票代码',
  `stock_name` string COMMENT '股票名称',
  `stock_name_en` string COMMENT '股票英文名称',
  `stock_type` string COMMENT '股票类型',
  `stock_plate` string COMMENT '股票所属板块',
  `money_type` string COMMENT '交收币种 [ CNY: 人民币, HKD: 港元, USD: 美元, SAR: 沙元 ]',
  `exchange_type` string COMMENT '交易市场 [ K: 香港,P: 美国,SA：沙特]',
  `entrust_bs` string COMMENT '买卖方向[1:买（buy）, 2 :卖(sell), 3:买入平仓(Shortsell Cover), 4:卖出开仓(Shortsell)]]',
  `entrust_way` string COMMENT '委托方式',
  `trade_exchange` string COMMENT '交易平台',
  `quantity` string COMMENT '总成交量',
  `price` string COMMENT '平均价格',
  `balance` decimal(32,9) COMMENT '交易金额',
  `settle_balance` decimal(32,9) COMMENT '交收金额',
  `sar_balance` decimal(32,9) COMMENT '沙元交收金额',
  `settle_date` string COMMENT '清算日期',
  `trade_date` string COMMENT '交易日期',
  `settlement_date` string COMMENT '交收日期',
  `money_settle_date` string COMMENT '钱交收日期',
  `holding_settle_date` string COMMENT '券交收日期',
  `fare0` decimal(32,9) COMMENT '佣金',
  `fare1` decimal(32,9) COMMENT '印花税',
  `fare2` decimal(32,9) COMMENT '交易费',
  `fare3` decimal(32,9) COMMENT '交易征费',
  `fare4` decimal(32,9) COMMENT '待用1',
  `fare5` decimal(32,9) COMMENT '待用2',
  `fare6` decimal(32,9) COMMENT '待用3',
  `fare7` decimal(32,9) COMMENT '待用4',
  `fare8` decimal(32,9) COMMENT '待用5',
  `fare9` decimal(32,9) COMMENT '',
  `farex` decimal(32,9) COMMENT '结算费',
  `fare10` decimal(32,9) COMMENT '预留字段',
  `delivery_method` string COMMENT '交收方式',
  `reference` string COMMENT '参考编号',
  `items` string COMMENT 'items项目',
  `transaction_type` string COMMENT '交易类型',
  `exchange_rate` decimal(32,9) COMMENT '账面汇率',
  `created_by` string COMMENT '创建人',
  `updated_by` string COMMENT '更新人',
  `created_date` string COMMENT '创建时间',
  `updated_date` string COMMENT '更新时间',
  `funds_account` string COMMENT '基金账号',
  `item_type` int comment '项目类型：1-股票/2-债券/3-基金',
  `hs_no` string  COMMENT '华盛号',
  `trade_time` string  COMMENT '交易时间(基金为发起时间)',
  `force_close` int comment '是否强制平仓'
  )
COMMENT '统一结单交易加工表'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';

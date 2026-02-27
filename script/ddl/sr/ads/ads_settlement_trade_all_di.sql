DROP TABLE IF EXISTS sahm_ads.ads_settlement_trade_all_di;
CREATE TABLE sahm_ads.ads_settlement_trade_all_di (
  `member_id` varchar(128) NULL COMMENT "会员id",
  `fund_account` varchar(128) NULL COMMENT "资金账户 base_money_account的 id",
  `statement_date` date NULL COMMENT "结单日期 ",
  `init_date` date NOT NULL COMMENT "分区日期 ",
  `data_type` tinyint(4) NULL COMMENT "数据类别 1:交易摘要,2:交易已结算,3:交易待结算",
  `sequence_no` varchar(128) NULL COMMENT "流水号trade_view的 id",
  `client_id` varchar(128) NULL COMMENT "客户账户 ",
  `account_owner_id` varchar(128) NULL COMMENT "客户账户 ",
  `statement_type` tinyint(4) NULL COMMENT "结单类型 ",
  `stock_code` varchar(300) NULL COMMENT "股票代码 ",
  `stock_name` varchar(300) NULL COMMENT "股票名称 ",
  `stock_name_en` varchar(300) NULL COMMENT "股票英文 名 称 ",
  `stock_type` varchar(300) NULL COMMENT "股票类型 ",
  `stock_plate` varchar(300) NULL COMMENT "股票所属 板 块 ",
  `money_type` varchar(20) NULL COMMENT "交收币种 CNY:人民币,HKD:港元,USD:美元,SAR:沙元 ",
  `exchange_type` varchar(20) NULL COMMENT "交易市场 K:香港,P:美国,SA:沙特",
  `entrust_bs` varchar(20) NULL COMMENT "买卖方向[1:买（buy）, 2 :卖(sell), 3:买入平仓(Shortsell Cover), 4:卖出开仓(Shortsell)]] ",
  `entrust_way` varchar(20) NULL COMMENT "委托方式 ",
  `trade_exchange` varchar(300) NULL COMMENT "交易平台 ",
  `quantity` varchar(300) NULL COMMENT "总成交量 ",
  `price` varchar(300) NULL COMMENT "平均价格",
  `balance` decimal(32, 9) NULL COMMENT "交易金额",
  `settle_balance` decimal(32, 9) NULL COMMENT "交收金额",
  `sar_balance` decimal(32, 9) NULL COMMENT "沙元交收金额 ",
  `settle_date` varchar(50) NULL COMMENT "清算日期",
  `trade_date` varchar(50) NULL COMMENT "交易日期",
  `settlement_date` varchar(50) NULL COMMENT "交收日期",
  `money_settle_date` varchar(50) NULL COMMENT "钱交收日期 ",
  `holding_settle_date` varchar(50) NULL COMMENT "券交收日期 ",
  `fare0` decimal(32, 9) NULL COMMENT "佣金",
  `fare1` decimal(32, 9) NULL COMMENT "印花税 ",
  `fare2` decimal(32, 9) NULL COMMENT "交易费 ",
  `fare3` decimal(32, 9) NULL COMMENT "交易征费 ",
  `fare4` decimal(32, 9) NULL COMMENT "待用1",
  `fare5` decimal(32, 9) NULL COMMENT "待用2",
  `fare6` decimal(32, 9) NULL COMMENT "待用3",
  `fare7` decimal(32, 9) NULL COMMENT "待用4",
  `fare8` decimal(32, 9) NULL COMMENT "待用5",
  `fare9` decimal(32, 9) NULL COMMENT "",
  `farex` decimal(32, 9) NULL COMMENT "结算费 ",
  `fare10` decimal(32, 9) NULL COMMENT "新加坡:备用,马来:印花税,沙特：备用",
  `delivery_method` varchar(256) NULL COMMENT "交收方式 ",
  `reference` varchar(256) NULL COMMENT "参考编号 ",
  `items` varchar(256) NULL COMMENT "items项目 ",
  `transaction_type` varchar(256) NULL COMMENT "交易类型 ",
  `exchange_rate` decimal(32, 9) NULL COMMENT "账面汇率",
  `created_date` varchar(128) NULL COMMENT "创建时间",
  `updated_date` varchar(128) NULL COMMENT "更新时间",
  `funds_account` string COMMENT '基金账号',
  `item_type` tinyint(4) default '1' comment '项目类型：1-股票/2-债券/3-基金',
  `hs_no` BIGINT  COMMENT '华盛号',
  `trade_time` DATETIME  COMMENT '交易时间(基金为发起时间)',
  `force_close` int comment '是否强制平仓'
) ENGINE=OLAP
DUPLICATE KEY(`member_id`, `fund_account`, `statement_date`, `init_date`, `data_type`)
COMMENT "统 一 结 单 交 易 模 块 "
PARTITION BY RANGE(init_date)(
    START ("2023-01-01") END ("2024-09-24") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p"
);

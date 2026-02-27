
CREATE TABLE `ads_statement_client_cashmovement_qi` (
  `member_id` bigint(20) NULL COMMENT "用户号",
  `capital_account` bigint(20) NOT NULL COMMENT "资金账号",
  `statement_date` varchar(10) NOT NULL COMMENT "季末日期",
  `init_date` date NOT NULL COMMENT "数据日期",
  `season_date` varchar(10) NOT NULL COMMENT "季度日期",
  `settlement_type` tinyint(4) NOT NULL COMMENT "结算类型：1-日  2-月",
  `trade_date` varchar(10) NOT NULL COMMENT "交易日期",
  `reference` varchar(50) NOT NULL COMMENT "参考编号",
  `settle_date` varchar(10) NULL COMMENT "结算日期",
  `client_id` varchar(20) NULL COMMENT "客户号",
  `account_owner_id` varchar(20) NULL COMMENT "bss客户号",
  `money_type` varchar(10) NULL COMMENT "币种",
  `exchange_type` varchar(10) NULL COMMENT "市场类型",
  `items` varchar(5000) NULL COMMENT "项目",
  `entrust_side`  varchar(10)  COMMENT  "交易方向",
  `stock_code`  varchar(100) COMMENT "股票代码",
  `stock_name` varchar(100) COMMENT  "股票名称",
  `stock_name_en`  varchar(100)  COMMENT  "沙股中文名称",
  `stock_name_sa`  varchar(100)  COMMENT  "沙股英文名称",
  `total_quantity` decimal(32,9) COMMENT  "数量",
  `average_price`  decimal(32,9) COMMENT  "均价",
  `debit_credit_amount` decimal128(32, 9) NULL COMMENT "借贷",
  `begin_cash_balance` decimal128(32, 9) NULL COMMENT "期初余额",
  `cash_balance` decimal128(32, 9) NULL COMMENT "期末现金余额",
  `local_begin_cash_balance` decimal128(32, 9) NULL COMMENT "新元等值期初结余",
  `local_cash_balance` decimal128(32, 9) NULL COMMENT "新元等值结余",
  `created_by` varchar(50) NULL COMMENT "创建人",
  `updated_by` varchar(50) NULL COMMENT "更新人",
  `created_time` datetime NULL COMMENT "创建时间",
  `updated_time` datetime NULL COMMENT "更新时间",
  `ds` date  COMMENT "数据日期",
  `items_sa` string COMMENT '项目-沙文'
) ENGINE=OLAP 
DUPLICATE KEY(`member_id`, `capital_account`, `statement_date`)
COMMENT "结单资金流水表"
PARTITION BY RANGE(`init_date`)
(PARTITION p2023 VALUES [("2023-01-01"), ("2024-01-01")))
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3 
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);

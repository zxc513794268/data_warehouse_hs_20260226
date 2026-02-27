CREATE TABLE `ads_settlement_stock_holding_di` (
  `capital_account` varchar(100) NOT NULL COMMENT "资金号",
  `member_id` varchar(20) NOT NULL COMMENT "会员ID",
  `statement_date` varchar(14) NOT NULL COMMENT "结单日期",
  `init_date` date NOT NULL COMMENT "分区日期",
  `client_id` varchar(20) NOT NULL COMMENT "客户号",
  `statement_type` tinyint(4) NULL COMMENT "结单类型{1：日结单；2：月结单；}",
  `exchange_type` varchar(10) NULL COMMENT "市场{1：HK；2：US；4：CN}",
  `account_category` tinyint(4) NULL COMMENT "账户类别{1：现金，2：MARGIN}",
  `stock_code` varchar(150) NULL COMMENT "股票编号",
  `stock_status` tinyint(4) NULL COMMENT "股票状态 1.正常 2.停牌",
  `stock_name` varchar(300) NULL COMMENT "股票名称",
  `stock_name_en` varchar(300) NULL COMMENT "股票英文名称",
  `stock_type` int(11) NULL COMMENT "股票类型{1:股票;2:债券;4:基金;8:涡轮;16:ETF;32:期权;64:信托;}",
  `current_share` decimal(32,9) NULL COMMENT "当前持仓",
  `money_type` varchar(10) NULL COMMENT "结算币种",
  `last_price` decimal(32,9) NULL COMMENT "收盘价，最新市价",
  `init_margin_ratio` decimal(32,9) NULL COMMENT "融资保证金比例",
  `short_selling_margin_freeze_ratio` decimal(32,9) NULL COMMENT " 沽空保证金冻结比例",
  `short_selling_margin_freeze_amount` decimal(32,9) NULL COMMENT " 沽空保证金冻结金额",
  `init_margin_amount` decimal(32,9) NULL COMMENT "沽空保证金比例",
  `init_short_margin_ratio` decimal(32,9) NULL COMMENT "初始保证金",
  `short_interest_rate` decimal(32,9) NULL COMMENT "融券利率",
  `market_value` decimal(32,9) NULL COMMENT "市值",
  `marginable_value` decimal(32,9) NULL COMMENT "mrmv",
  `summary_market_value_local` decimal(32,9) NULL COMMENT "總額，总持仓市值，新元",
  `summary_margin_value_local` decimal(32,9) NULL COMMENT "可抵押价值，总值，新元",
  `created_time` datetime NULL COMMENT "创建时间",
  `item_type` tinyint(4) default '1' comment '项目类型：1-股票/2-债券/3-基金',
  `funds_account` bigint comment '基金账号'
) ENGINE=OLAP
DUPLICATE KEY(`capital_account`, `member_id`, `statement_date`, `init_date`)
COMMENT "结单证券持仓表"
PARTITION BY RANGE(`init_date`)
(PARTITION p2023 VALUES [("2023-01-01"), ("2024-01-01")))
DISTRIBUTED BY HASH(`capital_account`) BUCKETS 8
PROPERTIES("replication_num" = "3","in_memory" = "false","storage_format" = "DEFAULT");
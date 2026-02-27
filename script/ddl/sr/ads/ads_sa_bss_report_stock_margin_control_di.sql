CREATE TABLE `ads_sa_bss_report_stock_margin_control_di` (
                                                             `init_date` date NULL COMMENT "报表日期",
                                                             `trade_date` date NULL COMMENT "报表日期",
                                                             `stock_account` bigint(20) NULL COMMENT "股票账号",
                                                             `member_id` bigint(20) NULL COMMENT "用户id",
                                                             `client_id` bigint(20) NULL COMMENT "客户id",
                                                             `stock_code` varchar(100) NULL COMMENT "股票代码",
                                                             `stock_name_en` varchar(300) NULL COMMENT "股票英文名称",
                                                             `delivery_quantity` decimal128(32, 9) NULL COMMENT "这里为合约乘数",
                                                             `settle_t2_share` decimal128(32, 9) NULL COMMENT "上上个交易日账面数量",
                                                             `settle_t1_share` decimal128(32, 9) NULL COMMENT "上个交易日账面数量",
                                                             `current_quantity` decimal128(32, 9) NULL COMMENT "交易日账面数量",
                                                             `exchange_type` varchar(20) NULL COMMENT "市场",
                                                             `deri_stock_code` varchar(100) NULL COMMENT "期权对应的正股代码",
                                                             `stock_type` int(11) NULL COMMENT "股票类型",
                                                             `underlying_price` decimal128(32, 9) NULL COMMENT "期权对应的正股收盘价",
                                                             `exposure` varchar(40) NULL COMMENT "期权敞口",
                                                             `money_type` varchar(11) NULL COMMENT "币种",
                                                             `last_price` decimal128(32, 9) NULL COMMENT "最新价",
                                                             `market_value` decimal128(32, 9) NULL COMMENT "市值",
                                                             `option_type` varchar(100) NULL COMMENT "期权类型",
                                                             `init_margin_amount` decimal128(32, 9) NULL COMMENT "风险保证金",
                                                             `keep_margin_amount` decimal128(32, 9) NULL COMMENT "维持保证金",
                                                             `short_sell_interest` decimal128(32, 9) NULL COMMENT "单只股票的卖空罚息",
                                                             `dividend_payable` decimal128(32, 9) NULL COMMENT "单只股票沽空（权益）应付股息",
                                                             `total_reduced_im` decimal128(32, 9) NULL COMMENT "最优组合单腿保证金之和",
                                                             `total_reduced_mm` decimal128(32, 9) NULL COMMENT "最优组合单腿保证金之和",
                                                             `position_status` int(11) NULL COMMENT "1:多. 2空"
) ENGINE=OLAP
DUPLICATE KEY(`init_date`, trade_date,`stock_account`, `member_id`, `client_id`)
COMMENT "33号报表"
PARTITION BY RANGE(init_date)(
    START ("2023-10-10") END ("2023-12-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Shanghai",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.history_partition_num" = "0",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
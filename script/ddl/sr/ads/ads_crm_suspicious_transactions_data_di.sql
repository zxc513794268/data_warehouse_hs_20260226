CREATE TABLE IF NOT EXISTS `ads_crm_suspicious_transactions_data_di` (
`init_date` date NULL COMMENT "数据日期",
`curr_date` date NULL COMMENT "实际日期",
`curr_time` varchar(200) NULL COMMENT "发生时间",
`client_id` varchar(200) NULL COMMENT "客户编号",
`entrust_no` varchar(200) NULL COMMENT "委托编号",
`stock_code` varchar(200) NULL COMMENT "证券代码",
`exception_type` varchar(20) NULL COMMENT "异常类型",
`exchange_type` varchar(20) NULL COMMENT "市场(SA)",
`client_name` varchar(200) NULL COMMENT "客户名称",
`entrust_bs` int(11) NULL COMMENT "买卖方向",
`entrust_price` decimal128(32, 9) NULL COMMENT "委托价格",
`entrust_amount` decimal128(32, 9) NULL COMMENT "委托数量",
`business_amount` decimal128(32, 9) NULL COMMENT "成交数量",
`gear_cnt` decimal128(32, 9) NULL COMMENT "档位价格（订单数量）",
`client_id_2` varchar(200) NULL COMMENT "客户编号",
`client_name_2` varchar(200) NULL COMMENT "客户名称",
`entrust_price_2` decimal128(32, 9) NULL COMMENT "委托价格",
`features` varchar(1000) NULL COMMENT "扩展字段",
`created_time` datetime NULL COMMENT "创建时间",
`updated_time` datetime NULL COMMENT "更新时间",
`pre_close` decimal128(32, 9) NULL COMMENT "上日股票收市价",
`entrustvspre` varchar(200) NULL COMMENT "客户委托价与上日收市价比较(格式XXX.XXX:XXX.XXX)",
`volume` decimal128(32, 9) NULL COMMENT "当日股票于市场总成交（格式XXX.XX股)",
`volume_ratio` varchar(200) NULL COMMENT "客户当日成交总量占当日市场该股票总成交百分比,格式XX.XXX%",
`close` decimal128(32, 9) NULL COMMENT "股票当日收市价",
`ave_close` decimal128(32, 9) NULL COMMENT "该股票当日的平均成交价格(格式XX.XXX)",
`reg_channel` varchar(200) NULL COMMENT "客户注册时的渠道号",
`biz_type` varchar(200) NULL COMMENT "是否为白名单用户"
) ENGINE=OLAP
DUPLICATE KEY(`init_date`, `curr_date`, `curr_time`, `client_id`, `entrust_no`, `stock_code`,`exception_type`,`exchange_type`)
COMMENT "可疑交易信息表"
PARTITION BY RANGE(`init_date`)
(PARTITION p2023 VALUES [("2023-01-01"), ("2024-01-01")))
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "false",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Shanghai",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.buckets" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
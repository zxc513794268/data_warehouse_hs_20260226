CREATE TABLE IF NOT EXISTS `ads_bss_report_branch_holding_detail_pat_di` (
`id` varchar(200) NULL COMMENT "唯一键",
`report_date` date NULL COMMENT "报表日期",
`asset_account_id` bigint(20) NULL COMMENT "资产账户ID",
`stock_code` varchar(200) NULL COMMENT "证券代码",
`fund_account` bigint(20) NULL COMMENT "资金账户ID",
`currency` varchar(200) NULL COMMENT "货币",
`trade_date` date NULL COMMENT "交易日期",
`account_owner_id` bigint(20) NULL COMMENT "客户ID",
`client_name` varchar(200) NULL COMMENT "客户姓名",
`wht_rate` decimal(32, 9) NULL COMMENT "预扣税优惠税率",
`client_category` varchar(200) NULL COMMENT "客户账户类型:C or M",
`stock_name` varchar(200) NULL COMMENT "证券名称",
`stock_type` varchar(200) NULL COMMENT "证券类型",
`market` varchar(200) NULL COMMENT "市场",
`account_status` bigint(20) NULL COMMENT "账户状态",
`current_share` decimal(32, 9) NULL COMMENT "当前数量",
`holding` decimal(32, 9) NULL COMMENT "已交收数量",
`underdue` decimal(32, 9) NULL COMMENT "未交收数量",
`net_holding` decimal(32, 9) NULL COMMENT "账面数量",
`unavailability` decimal(32, 9) NULL COMMENT "做多不可卖数量",
`available` decimal(32, 9) NULL COMMENT "做多可卖数量",
`market_price` decimal(32, 9) NULL COMMENT "市场价",
`net_stock_market_value` decimal(32, 9) NULL COMMENT "证券市值",
`stock_market_value` decimal(32, 9) NULL COMMENT "证券市值",
`fx_rate` decimal(32, 9) NULL COMMENT "汇率",
`custodian_id` bigint(20) NULL COMMENT "托管商ID",
`custodian` varchar(200) NULL COMMENT "托管商",
`sub_custodian` varchar(200) NULL COMMENT "托管子仓",
`trade_platform` varchar(200) NULL COMMENT "平台",
`suspend_status` varchar(200) NULL COMMENT "冻结状态",
`shortable` varchar(200) NULL COMMENT "可沽空",
`inflated_share` bigint(20) NULL COMMENT "虚增虚减",
`balance_log_date` bigint(20) NULL COMMENT "营业日",
`statement_category` int(11) NULL COMMENT "结算方式"
) ENGINE=OLAP
DUPLICATE KEY(`id`, `report_date`, `asset_account_id`, `stock_code`)
COMMENT "OLAP"
PARTITION BY RANGE(`report_date`)
(PARTITION p2023 VALUES [("2023-01-01"), ("2024-01-01")))
DISTRIBUTED BY HASH(`report_date`) BUCKETS 8
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
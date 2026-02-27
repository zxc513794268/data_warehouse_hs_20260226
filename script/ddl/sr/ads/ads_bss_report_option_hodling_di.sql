CREATE TABLE sahm_ads.ads_sa_bss_report_option_holding_di (
    `report_date` date COMMENT '报表日期(营业日)yyyy-MM-dd',
    `market` varchar(16) COMMENT '市场',
    `stock_code` varchar(64) COMMENT '证券代码',
    `client_id` varchar(16) COMMENT '客户号',
    `fund_account` varchar(16) COMMENT '资金账号',
    `market_price` decimal128(32,9) COMMENT '收盘价',
    `client_name` varchar(128) COMMENT '客户姓名',
    `account_status` int COMMENT '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠',
    `nationality` varchar(16) COMMENT '国籍',
    `money_account_category` varchar(16) COMMENT '账户类别CASH\MARGIN\Comprehensive',
    `money_type` varchar(16) COMMENT '币种',
    `position_status` varchar(16) COMMENT '证券多空状态 当position状态=1：做多 当position状态=2.为做空',
    `holding` decimal128(32,9) COMMENT '已交收数量（区分做多和沽空，沽空为负数）',
    `underdue` decimal128(32,9) COMMENT '未交收数量 （区分做多和沽空，沽空为负数）',
    `net_holding` decimal128(32,9) COMMENT '当前数量（账面数量）',
    `current_quantity` decimal128(32,9) COMMENT '期权持仓数量',
    `unavailability` decimal128(32,9) COMMENT '不可用数量',
    `available` decimal128(32,9) COMMENT '可用数量',
    `notional_amount` decimal128(32,9) COMMENT '名义金额',
    `net_market_value` decimal128(32,9) COMMENT '账面市值',
    `custodian` varchar(16) COMMENT '托管商',
    `sub_custodian` varchar(64) COMMENT '子仓',
    `trade_platform` varchar(64) COMMENT '交易平台',
    `wht_rate` decimal128(32,9) COMMENT '预扣税优惠税率 （%）',
    `custodian_account_number` varchar(64) COMMENT '托管商账户',
    `init_margin` decimal128(32,9) COMMENT '期权保证金',
    `average_cost` decimal128(32,9) COMMENT '合约成本',
    `mtm_profit` decimal128(32,9) COMMENT '浮动盈亏',
    `created_by` string COMMENT '创建人',
    `updated_by` string COMMENT '更新人',
    `created_time` datetime COMMENT '创建时间',
    `updated_time` datetime COMMENT '更新时间',
    `report_uuid` string COMMENT '唯一标识regexp_replace(reflect("java.util.UUID", "randomUUID"), "-", "")'
) ENGINE=OLAP
DUPLICATE KEY(`report_date`, `market`, `stock_code`, `client_id`, `fund_account`)
COMMENT "92号报表-期权持仓"
PARTITION BY RANGE(`report_date`)
(
	START ("2023-08-01") END ("2023-11-10") EVERY (INTERVAL 1 day)
)
DISTRIBUTED BY HASH(`report_date`) BUCKETS 3
PROPERTIES (
	"replication_num" = "3",
	"dynamic_partition.enable" = "true",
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
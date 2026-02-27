CREATE TABLE sahm_ads.ads_bss_report_account_interest_log_di (
`report_date` date NULL COMMENT "报表日期",
 `debit_start_date` int(11) NULL COMMENT "欠款开始日期",   
 `client_id` bigint(20) NULL COMMENT "恒生号",   
 `base_money_account_id` bigint(20) NULL COMMENT "资金号",   
 `money_type` varchar(10) NULL COMMENT "币种",   
 `period` varchar(25) NULL COMMENT "欠款区间",   
 `principal_amount` decimal128(32, 9) NULL COMMENT "欠款金额",   
 `market` varchar(10) NULL COMMENT "市场",   
 `trade_date` int(11) NULL COMMENT "交易日期",   
 `account_owner_id` bigint(20) NULL COMMENT "客户号",   
 `account_asset_id` bigint(20) NULL COMMENT "账户资产id",   
 `english_name` varchar(100) NULL COMMENT "英文名",   
 `chinese_name` varchar(100) NULL COMMENT "中文名",   
 `account_category` varchar(6) NULL COMMENT "账户类别",   
 `org_type` varchar(6) NULL COMMENT "客户类别,1=个人；2=机构；3=自营",   
 `asset_status` varchar(6) NULL COMMENT "账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠",   
 `debit_days` int(11) NULL COMMENT "欠款天数",   
 `interest_rate` decimal128(32, 9) NULL COMMENT "罚息利率",   
 `interest_amount` decimal128(32, 9) NULL COMMENT "期间罚息金额",   
 `total_overdue_interest` decimal128(32, 9) NULL COMMENT "总罚息",   
 `created_by` varchar(50) NULL COMMENT "创建人",   
 `updated_by` varchar(50) NULL COMMENT "更新人",   
 `created_time` datetime NULL COMMENT "创建时间",   
 `updated_time` datetime NULL COMMENT "更新时间",   
 `report_uuid` varchar(512) NULL COMMENT "唯一标识" 
) ENGINE=OLAP 
DUPLICATE KEY(`report_date`, `debit_start_date`, `client_id`, `base_money_account_id`, `money_type`) 
COMMENT "27号报表-记录每月罚息归本用户客户利息归本"
DISTRIBUTED BY HASH(`report_date`) BUCKETS 3 
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
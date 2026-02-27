- sr ddl 风控01报表
DROP TABLE IF EXISTS sahm_ads.ads_bss_report_margin_load_balance_summary_di;
CREATE TABLE sahm_ads.ads_bss_report_margin_load_balance_summary_di
(
	`ds`                         date              NOT NULL   COMMENT '数据日期',
    `client_id`                  varchar(64)       NOT NULL   COMMENT '恒生号',
    `fund_account`               varchar(64)       NOT NULL   COMMENT '资金账号',
    `english_name`               varchar(128)      NULL       COMMENT '客户英文名',
    `money_account_category`     varchar(128)      NULL       COMMENT '账户类别',
    `money_account_status`       varchar(128)      NULL       COMMENT '账户状态',
    `org_flag`                   varchar(128)      NULL       COMMENT '客户类别 1：个人，2：机构，3：自营',
    `owner_status`               varchar(128)      NULL       COMMENT '客户状态 1：正常，2：冻结，3：挂失，4：销户，5：休眠',
    `unadjust_load_balance_sar`  decimal(32,9)     NULL       COMMENT '账面结余',
    `unadjust_load_balance_usd`  decimal(32,9)     NULL       COMMENT '账面结余',
    `unadjust_load_balance_cny`  decimal(32,9)     NULL       COMMENT '账面结余',
    `unadjust_load_balance_hkd`  decimal(32,9)     NULL       COMMENT '账面结余',
    `credit_balance_sar`         decimal(32,9)     NULL       COMMENT '账面余额',
    `credit_balance_usd`         decimal(32,9)     NULL       COMMENT '账面余额',
    `credit_balance_cny`         decimal(32,9)     NULL       COMMENT '账面余额',
    `credit_balance_hkd`         decimal(32,9)     NULL       COMMENT '账面余额',
    `first_stock_name`           varchar(128)      NULL       COMMENT '持仓第一股票名称',
    `first_stock_code`           varchar(128)      NULL       COMMENT '持仓第一股票代码',
    `first_stock_value`          decimal(32,9)     NULL       COMMENT '持仓第一股票市值',
    `fisrt_value_of_total_per`   varchar(64)       NULL       COMMENT '持仓第一股票占比',
    `second_stock_name`          varchar(128)      NULL       COMMENT '持仓第二股票名称',
    `second_stock_code`          varchar(128)      NULL       COMMENT '持仓第二股票代码',
    `second_stock_value`         decimal(32,9)     NULL       COMMENT '持仓第二股票市值',
    `second_value_of_total_per`  varchar(64)       NULL       COMMENT '持仓第二股票占比',
    `third_stock_name`           varchar(128)      NULL       COMMENT '持仓第三股票名称',
    `third_stock_code`           varchar(128)      NULL       COMMENT '持仓第三股票代码',
    `third_stock_value`          decimal(32,9)     NULL       COMMENT '持仓第三股票市值',
    `third_value_of_total_per`   varchar(64)       NULL       COMMENT '持仓第三股票占比',
    `market_value_sar`           decimal(32,9)     NULL       COMMENT '股票市值',
    `market_value_usd`           decimal(32,9)     NULL       COMMENT '股票市值',
    `market_value_cny`           decimal(32,9)     NULL       COMMENT '股票市值',
    `market_value_hkd`           decimal(32,9)     NULL       COMMENT '股票市值',
    `usd_rate`                   decimal(22,8)     NULL       COMMENT '账面汇率',
    `hkd_rate`                   decimal(22,8)     NULL       COMMENT '账面汇率',
    `chn_rate`                   decimal(22,8)     NULL       COMMENT '账面汇率',
    `load_data_time`             varchar(64)       NULL       COMMENT '数据写入hive表时间',
	`init_date`                  date              NULL       COMMENT '数据日期'
) ENGINE=OLAP
PRIMARY KEY(ds, client_id, fund_account)
COMMENT "风控01报表crt010"
PARTITION BY RANGE(ds)
(PARTITION p20231101 VALUES [("2023-11-01"), ("2025-11-01")))
DISTRIBUTED BY HASH(client_id) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Shanghai",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.buckets" = "2",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
CREATE TABLE IF NOT EXISTS ads_bss_report_client_analysis_turnover_di (
calculate_date                        date             NULL       COMMENT '汇总月份最后日期'
,calculate_month                      VARCHAR(200)     NULL       COMMENT '汇总月份'
,fund_account                         BIGINT           NULL       COMMENT '资金账号'
,account_owner_id                     BIGINT           NULL       COMMENT '客户账号'
,account_type                         BIGINT           NULL       COMMENT '账户类别'
,member_id                            BIGINT           NULL       COMMENT '用户ID'
,init_date                            VARCHAR(200)     NULL       COMMENT '报表日期'
,current_month_turnover               decimal(32,9)    NULL       COMMENT '当月成交金额'
,monthly_commission                   decimal(32,9)    NULL       COMMENT '当月佣金额'
,pre_month_turnover                   decimal(32,9)    NULL       COMMENT '上月成交金额'
,current_year_turnover                decimal(32,9)    NULL       COMMENT '当年成交金额'
,current_year_commission              decimal(32,9)    NULL       COMMENT '当年佣金额'
,last_year_turnover                   decimal(32,9)    NULL       COMMENT '上年成交金额'
,current_balance                      decimal(32,9)    NULL       COMMENT '客户当月最后一个交易日的资金余额'
,english_name                         VARCHAR(200)     NULL       COMMENT '客户英文名'
,client_type                          BIGINT           NULL       COMMENT '客户类别'
) ENGINE=OLAP
DUPLICATE KEY(`calculate_date`,`calculate_month`, `fund_account`, `account_owner_id`,`account_type`)
COMMENT "OLAP"
PARTITION BY RANGE(`calculate_date`)
(PARTITION p2023 VALUES [('2023-01-01'), ('2024-01-01')))
DISTRIBUTED BY HASH(`calculate_date`) BUCKETS 8
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
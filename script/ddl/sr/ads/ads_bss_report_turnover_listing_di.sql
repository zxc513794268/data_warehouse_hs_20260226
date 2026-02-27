CREATE TABLE IF NOT EXISTS `ads_bss_report_turnover_listing_di` (
    report_date                           date           NULL         COMMENT '报表日期'
    ,fund_account                         BIGINT         NULL         COMMENT '资金账号'
    ,currency                             BIGINT         NULL         COMMENT '币种'
    ,trade_date                           VARCHAR(200)   NULL         COMMENT '交易日期'
    ,market                               BIGINT         NULL         COMMENT '市场'
    ,account_owner_id                     BIGINT         NULL         COMMENT '客户账号'
    ,asset_account_id                     BIGINT         NULL         COMMENT '资产账号'
    ,client_org_flag                      BIGINT         NULL         COMMENT '客户类型'
    ,english_name                         VARCHAR(200)   NULL         COMMENT '客户英文名'
    ,chinese_name                         VARCHAR(200)   NULL         COMMENT '客户沙特名'
    ,account_category                     BIGINT         NULL         COMMENT '账户类型'
    ,owner_open_date                      VARCHAR(200)   NULL         COMMENT '开户日期'
    ,commission                           decimal(32,9)  NULL         COMMENT '佣金'
    ,turnover                             decimal(32,9)  NULL         COMMENT '成交量'
    ,buy_count                            BIGINT         NULL         COMMENT '买入次数'
    ,sell_count                           BIGINT         NULL         COMMENT '卖出次数'
    ,book_trading_limit                   decimal(32,9)  NULL         COMMENT '账面汇率交易额度'
    ,book_credit_limit                    decimal(32,9)  NULL         COMMENT '账面汇率信用额度'
    ,spot_trading_limit                   decimal(32,9)  NULL         COMMENT '即期汇率交易额度'
    ,spot_credit_limit                    decimal(32,9)  NULL         COMMENT '即期汇率信用额度'
    ,plat_trading_limit                   decimal(32,9)  NULL         COMMENT '交易所汇率交易额度'
    ,plat_credit_limit                    decimal(32,9)  NULL         COMMENT '交易所汇率信用额度'
    ,last_trade_date                      VARCHAR(200)   NULL         COMMENT '最后交易日期'
    ,adviser_code                         VARCHAR(200)   NULL         COMMENT '经纪人账号'
    ,create_time                          datetime       NULL         COMMENT '创建时间'
    ,update_time                          datetime       NULL         COMMENT '更新时间'
    ,trade_platform                       BIGINT         NULL         COMMENT '交易平台'
    ,balance_log_date                     VARCHAR(200)   NULL         COMMENT '营业日'
) ENGINE=OLAP
DUPLICATE KEY(`report_date`, `fund_account`, `currency`)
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
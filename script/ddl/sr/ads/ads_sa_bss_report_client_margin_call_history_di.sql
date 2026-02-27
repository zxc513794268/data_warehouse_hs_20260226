--@author:   junpeng.quan
--@time:     2024/8/19 20:02
--@version:  1.0.0
--@desc:     沙特203合规报表建表语句
--@modify:

USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_bss_report_client_margin_call_history_di;

CREATE TABLE ads_sa_bss_report_client_margin_call_history_di
(
    `init_date`                       DATE COMMENT "数据日期",
    `account_owner_id`                BIGINT COMMENT "客户号(带市场)",
    `fund_account`                    BIGINT COMMENT "资金账号",
    `margin_call_amount_ccy`          VARCHAR(10) COMMENT "追保金币种:USD/SAR",
    `sa_trade_status`                 TINYINT COMMENT "沙股交易日状态: 1-是，0-否",
    `us_trade_status`                 TINYINT COMMENT "美股交易日状态: 1-是，0-否",
    `client_id`                       BIGINT COMMENT "客户号",
    `sahm_no`                         BIGINT COMMENT "sahm no",
    `client_name`                     VARCHAR(200) COMMENT "客户姓名",
    `client_type`                     VARCHAR(20) COMMENT "账号类别:Cash/Margin/Comprehensive",
    `margin_call_amount`              DECIMAL(32, 9) COMMENT "追保金金额",
    `risk_ratio`                      DECIMAL(32, 9) COMMENT "风险比例",
    `deposit_amount`                  DECIMAL(32, 9) COMMENT "当日入金金额",
    `deposit_remark`                  VARCHAR(100) COMMENT "当日入金明细说明，格式:SAR:3.00(币种：金额)",
    `transfer_in_stock_value`         DECIMAL(32, 9) COMMENT "当日转入股票市值",
    `transfer_in_stock_remark`        VARCHAR(500) COMMENT "当日转入股票代码,格式: TENCENT:1@32.00(股票代码:数量@收盘价)",
    `inner_deposit_amount`            DECIMAL(32, 9) COMMENT "当日内部资金转入金额",
    `inner_deposit_remark`            VARCHAR(200) COMMENT "当日内部资金转入明细，格式::SAR:3.00(币种：金额)",
    `inner_transfer_stock_value`      DECIMAL(32, 9) COMMENT "当日内部股票转入市值",
    `inner_transfer_stock_remark`     VARCHAR(200) COMMENT "当日内部股票转入明细,格式: TENCENT:1@32.00(股票代码：数量@市值)",
    `margin_call_closeout_trd_amt`    DECIMAL(32, 9) COMMENT "追保平仓交易金额",
    `margin_call_closeout_reduced_im` DECIMAL(32, 9) COMMENT "追保平仓减少IM",
    `force_closeout_trd_amt`          DECIMAL(32, 9) COMMENT "强制平仓交易金额",
    `force_closeout_reduced_im`       DECIMAL(32, 9) COMMENT "强制平仓减少IM",
    `force_closeout_trd_cnt`          INT COMMENT "强制平仓交易次数",
    `stock_market_value`              DECIMAL(32, 9) COMMENT "持仓市值",
    `mta`                             DECIMAL(32, 9) COMMENT "MTA",
    `margin_call_notification_time`   VARCHAR(100) COMMENT "追保通知时间, 格式:yyyy-MM-dd HH:mm:ss，多个时间以;分割",
    `margin_call_notification_times`  INT COMMENT "当天追保通知次数",
    `scene_type`                      VARCHAR(3) COMMENT "场景类型： A-所有风险比率小于0的客户 B-当日盘中有触发风险比率<0，且触发了平仓（有平仓记录）且不再A中的客户 C-当日盘中有触发追保通知，且不在A和B中的客户",
    `created_time`                    DATETIME COMMENT "创建时间",
    `created_by`                      VARCHAR(100) COMMENT "创建人"
) ENGINE=OLAP
DUPLICATE  KEY(`init_date`, `account_owner_id`, `fund_account`, `margin_call_amount_ccy`)
COMMENT "沙特203合规报表"
PARTITION BY RANGE(`init_date`)(
    START ("2024-01-01") END ("2025-10-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`init_date`, `account_owner_id`) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p",
    "enable_persistent_index" = "true"
);
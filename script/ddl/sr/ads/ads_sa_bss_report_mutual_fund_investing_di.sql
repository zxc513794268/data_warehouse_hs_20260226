/*
@author:   junpeng.quan
@time:     2025/5/8 14:33
@version:  1.0.0
@desc:     沙特206号报表-starrocks建表语句
@modify:   
*/

USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_bss_report_mutual_fund_investing_di;

CREATE TABLE ads_sa_bss_report_mutual_fund_investing_di
(
    `init_date`                    DATE NOT NULL COMMENT '数据日期',
    `account_owner_id`             INT  NOT NULL COMMENT '客户号(即account owner id)',
    `sahm_id`                      INT  NOT NULL COMMENT 'sahm_id',
    `client_name`                  VARCHAR(200) COMMENT '客户姓名',
    `murabaha_asset_account`       INT COMMENT '资金账号',
    `inverstor_id`                 VARCHAR(30) COMMENT '投资者账号',
    `csd_account`                  VARCHAR(30) COMMENT 'CSD账号',
    `contract_type`                VARCHAR(20) COMMENT 'Free Margin/Murabaha',
    `murabaha_contract_no`         INT COMMENT 'Murabaha合约号',
    `funds_margin_source`          VARCHAR(100) COMMENT '合约资金来源，依赖上游数据（暂时置空）',
    `margin_status`                VARCHAR(50) COMMENT '合约状态：PRE_NORMAL、 NORMAL、 FROZEN、 PRE_CLOSED、 CLOSED、 ABORT、 APPLY_CLOSED',
    `margin_start_date`            INT COMMENT '合约开始生效日期',
    `contract_date`                INT COMMENT '合约预计结束日期',
    `margin_end_date`              INT COMMENT '合约实际结束日期',
    `interest`                     DECIMAL(32, 9) COMMENT '融资利率：总收费 /融资额度，目前基本是8%',
    `currency`                     VARCHAR(10) COMMENT '币种',
    `facility_limit_amount`        DECIMAL(32, 9) COMMENT '融资借款额',
    `profit_interest_fee`          DECIMAL(32, 9) COMMENT 'murabaha profit interest 费用＋murabaha profit interest vat 费用',
    `account_opening_date`         INT COMMENT '实际开户时间即账户真正激活时间，同48号报表',
    `transaction_reference`        VARCHAR(30) COMMENT '流水编号',
    `d_w`                          VARCHAR(3) COMMENT '流水方向是扣钱/加钱',
    `transaction_type`             VARCHAR(100) COMMENT '流水类型',
    `transaction_date`             INT COMMENT '流水日期',
    `total_amount_paid`            DECIMAL(32, 9) COMMENT '发生金额',
    `narrative`                    VARCHAR(200) COMMENT '备注说明',
    `input_person`                 VARCHAR(50) COMMENT '操作员编号',
    `bank_name`                    VARCHAR(100) COMMENT '银行名称',
    `bank_account`                 VARCHAR(30) COMMENT '银行账号',
    `order_col`                    INT COMMENT '排序列，无实际意义',
    `money_account_balance_log_id` INT COMMENT '资金流水表中的业务id',
    `created_time`                 DATETIME COMMENT '数据创建时间',
    `created_by`                   VARCHAR(50) COMMENT '创建人'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`, `account_owner_id`)
COMMENT "206号报表-Sahm Capital Mutual Fund Investing activity"
DISTRIBUTED BY HASH(`init_date`, `account_owner_id`) BUCKETS 3
PROPERTIES (
    "replication_num" = "3",
    "in_memory" = "false",
    "storage_format" = "DEFAULT",
    "enable_persistent_index" = "true",
    "compression" = "LZ4"
);
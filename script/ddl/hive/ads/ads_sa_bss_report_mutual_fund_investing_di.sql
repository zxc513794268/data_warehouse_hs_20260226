/*
@author:   junpeng.quan
@time:     2025/5/8 14:03
@version:  1.0.0
@desc:     沙特206号报表hive建表语句
@modify:   
*/

USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_bss_report_mutual_fund_investing_di;

CREATE EXTERNAL TABLE ads_sa_bss_report_mutual_fund_investing_di
(
    `init_date`                    STRING COMMENT '数据日期',
    `sahm_id`                      STRING COMMENT 'sahm_id',
    `account_owner_id`             STRING COMMENT '客户号(即account owner id)',
    `client_name`                  STRING COMMENT '客户姓名',
    `murabaha_asset_account`       STRING COMMENT '资金账号',
    `inverstor_id`                 STRING COMMENT '投资者账号',
    `csd_account`                  STRING COMMENT 'CSD账号',
    `contract_type`                STRING COMMENT 'Free Margin/Murabaha',
    `murabaha_contract_no`         STRING COMMENT 'Murabaha合约号',
    `funds_margin_source`          STRING COMMENT '合约资金来源，依赖上游数据（暂时置空）',
    `margin_status`                STRING COMMENT '合约状态：PRE_NORMAL、 NORMAL、 FROZEN、 PRE_CLOSED、 CLOSED、 ABORT、 APPLY_CLOSED',
    `margin_start_date`            STRING COMMENT '合约开始生效日期',
    `contract_date`                STRING COMMENT '合约预计结束日期',
    `margin_end_date`              STRING COMMENT '合约实际结束日期',
    `interest`                     DECIMAL(32, 9) COMMENT '融资利率：总收费 /融资额度，目前基本是8%',
    `currency`                     STRING COMMENT '币种',
    `facility_limit_amount`        DECIMAL(32, 9) COMMENT '融资借款额',
    `profit_interest_fee`          DECIMAL(32, 9) COMMENT 'murabaha profit interest 费用＋murabaha profit interest vat 费用',
    `account_opening_date`         STRING COMMENT '实际开户时间即账户真正激活时间，同48号报表',
    `transaction_reference`        STRING COMMENT '流水编号',
    `d_w`                          STRING COMMENT '流水方向是扣钱/加钱',
    `transaction_type`             STRING COMMENT '流水类型',
    `transaction_date`             STRING COMMENT '流水日期',
    `total_amount_paid`            DECIMAL(32, 9) COMMENT '发生金额',
    `narrative`                    STRING COMMENT '备注说明',
    `input_person`                 STRING COMMENT '操作员编号',
    `bank_name`                    STRING COMMENT '银行名称',
    `bank_account`                 STRING COMMENT '银行账号',
    `order_col`                    INT COMMENT '排序列，无实际意义',
    `money_account_balance_log_id` INT COMMENT '资金流水表中的业务id',
    `created_time`                 TIMESTAMP COMMENT '数据创建时间',
    `created_by`                   STRING COMMENT '创建人'
)
    COMMENT '206号报表-Sahm Capital Mutual Fund Investing activity'
    PARTITIONED BY (
        `ds` STRING)
    STORED AS PARQUET;



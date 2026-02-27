CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_bss_report_trust_account_di`(
     `business_date`            DATE           COMMENT '营业日'
    ,`account_owner_id`         BIGINT         COMMENT  '柜台客户id'
    ,`org_flag`                 TINYINT        COMMENT  '客户类型:0,1,2,3,4等'
    ,`account_type`             VARCHAR(10)    COMMENT  '账户类型:C/M'
    ,`fund_account`             BIGINT         COMMENT  '资金账号'
    ,`english_name`             VARCHAR(600)   COMMENT  '英文名'
    ,`ae_code`                  VARCHAR(50)    COMMENT  '经纪人(默认1000)'
    ,`money_type`               VARCHAR(10)    COMMENT  '币种:USD'
    ,`product`                  VARCHAR(10)    COMMENT  '产品类型:NA(cash/margin)'
    ,`client_type`              VARCHAR(50)    COMMENT  '客户类型:1-PERSONAL,2-ORGANIZATION等'
    ,`amount_segregated_pre`    DECIMAL(32,9)  COMMENT  '昨日隔离银行中的金额'
    ,`available_balance_pre`    DECIMAL(32,9)  COMMENT  '昨日已交收金额'
    ,`today_settlement`         DECIMAL(32,9)  COMMENT  '今天要交收的金额'
    ,`net_balance_before_2001`  DECIMAL(32,9)  COMMENT  '除去2001的净金额'
    ,`internal_transfer_in`     DECIMAL(32,9)  COMMENT  '当前交易日内部转入的资金流水金额汇总(预留)'
    ,`internal_transfer_out`    DECIMAL(32,9)  COMMENT  '当前交易日内部转出的资金流水金额汇总(预留)'
    ,`short_sell_im_t1`         DECIMAL(32,9)  COMMENT  '上一日客户沽空保证金冻结金额(预留)'
    ,`received_cash_collateral` DECIMAL(32,9)  COMMENT  '可以取出的沽空現金保證金(预留)'
    ,`change`                   DECIMAL(32,9)  COMMENT  '变动金额'
    ,`amount_segregated`        DECIMAL(32,9)  COMMENT  'T日隔离银行中的金额'
    ,`repayment_of_margin`      DECIMAL(32,9)  COMMENT  '保证金贷款还款/保证金贷款借入'
    ,`option_exercise_assignment` DECIMAL(32,9)  COMMENT  '延期期权行权'
    ,`pre_sell`                 DECIMAL(32,9)  COMMENT  '前一天结转的净卖出交易'
    ,`pre_buy_remaining`        DECIMAL(32,9)  COMMENT  '前一天净买入交易的剩余余额'
    ,`t_sell`                   DECIMAL(32,9)  COMMENT  '净卖出交易今天要结算并且总是零(置空)'
    ,`t_buy_initial`            DECIMAL(32,9)  COMMENT  '今日将结算净买入交易'
    ,`pre_2001`                   DECIMAL(32,9)  COMMENT  'T日2001报表的总金额'
    ,`created_by`               VARCHAR(50)    COMMENT  '创建人'
    ,`updated_by`               VARCHAR(50)    COMMENT  '更新人'
    ,`created_time`             DATETIME       COMMENT  '创建时间'
    ,`updated_time`             DATETIME       COMMENT  '更新时间'
    ,`is_us_settle_day`         TINYINT        COMMENT  '是否美股交收日'
    ,`is_sa_settle_day`         TINYINT        COMMENT  '是否美股交收日'
    ,`next_us_settle_day`       DATE           COMMENT  '下一个美股交收日'
    ,`is_t1_set0`               TINYINT        COMMENT  'pat底层数据当天settle_t1_amount交收金额是否置为0'
    ,`last_business_date`       DATE           COMMENT  '上一个营业日'
    ,`is_deleted_day`           TINYINT        COMMENT  '当天数据是否删除'
) ENGINE=OLAP
DUPLICATE KEY(business_date, account_owner_id, org_flag)
COMMENT "沙特报表-15号报表"
PARTITION BY RANGE(business_date)(
    START ("2023-10-01") END ("2025-05-15") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(business_date) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "enable_persistent_index" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);
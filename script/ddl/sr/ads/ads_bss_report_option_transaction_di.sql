CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_bss_report_option_transaction_di`(
     balance_log_date     DATE         COMMENT  '营业日期'
    ,account_owner_id     BIGINT         COMMENT  '客户号'
    ,org_flag             INT            COMMENT  '客户类型'
    ,money_account_status INT            COMMENT  '账户状态'
    ,ae_code              VARCHAR(30)    COMMENT  '经纪人号'
    ,stock_code           VARCHAR(300)   COMMENT  '股票代码'
    ,money_type           VARCHAR(10)    COMMENT  '币种:USD/HKD/SAR等'
    ,settlement_type      VARCHAR(20)    COMMENT  '结算方式'
    ,exchange_type        VARCHAR(10)    COMMENT  '市场:P-美股'
    ,trade_date           DATE           COMMENT  '交易日'
    ,settlement_date      INT           COMMENT  '交收日'
    ,asset_account_id     BIGINT         COMMENT  '证券号'
    ,account_owner_status INT            COMMENT  '客户状态'
    ,client_code          VARCHAR(300)   COMMENT  '客户号-资金号'
    ,client_name          VARCHAR(300)   COMMENT  'bss客户英文名'
    ,ref_no               BIGINT         COMMENT  '交易合同号(即底表id)'
    ,platform             VARCHAR(300)   COMMENT  '平台'
    ,comm_code            VARCHAR(300)   COMMENT  '期权正股代码(期权代码空格前缀)'
    ,option_type          VARCHAR(10)    COMMENT  '期权类型:C-Call/P-Put(其余为null-NOT_SETUP)'
    ,product_type         int            COMMENT  '期权产品类型'
    ,entrust_bs           INT            COMMENT  '交易方向:1/2/3/4等'
    ,long_short           VARCHAR(10)    COMMENT  '交易类型:Long/Short'
    ,total_quantity       DECIMAL(32,9)  COMMENT  '交易数量'
    ,trade_price          DECIMAL(32,9)  COMMENT  '交易价格'
    ,multiplier           DECIMAL(32,9)  COMMENT  '合约乘数'
    ,strike_price         DECIMAL(32,9)  COMMENT  '执行价格'
    ,expiry_date          INT           COMMENT  '到期日期'
    ,gloss_amount         DECIMAL(32,9)  COMMENT  '成交金额'
    ,net_amount           DECIMAL(32,9)  COMMENT  '交收金额'
    ,total_cost           DECIMAL(32,9)  COMMENT  '总费用'
    ,ibond_interest       DECIMAL(32,9)  COMMENT  '买卖债券费用'
    ,fare0                DECIMAL(32,9)  COMMENT  '交易佣金(P:Commision)'
    ,fare1                DECIMAL(32,9)  COMMENT  'P:US SEC Fee'
    ,fare2                DECIMAL(32,9)  COMMENT  'P:Transaction Fee'
    ,fare3                DECIMAL(32,9)  COMMENT  ''
    ,fare4                DECIMAL(32,9)  COMMENT  'P:Regulatory Fee(期权)'
    ,fare5                DECIMAL(32,9)  COMMENT  'P: clearing fee(期权)'
    ,fare6                DECIMAL(32,9)  COMMENT  '平台费(P:Platform Fee)'
    ,fare7                DECIMAL(32,9)  COMMENT  'P:Exchange Fee'
    ,fare8                DECIMAL(32,9)  COMMENT  ''
    ,fare9                DECIMAL(32,9)  COMMENT  ''
    ,farex                DECIMAL(32,9)  COMMENT  'P:Delivery Fee(美交收费)'
    ,farey                DECIMAL(32,9)  COMMENT  ''
    ,created_by           VARCHAR(50)    COMMENT  '创建人'
    ,updated_by           VARCHAR(50)    COMMENT  '更新人'
    ,created_time         DATETIME       COMMENT  '创建时间'
    ,updated_time         DATETIME       COMMENT  '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(balance_log_date,account_owner_id,org_flag,money_account_status)
COMMENT "95号美股期权成交报表"
PARTITION BY RANGE(balance_log_date)(
    START ("2023-01-01") END ("2023-10-28") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(balance_log_date) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);
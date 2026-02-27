CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_bss_report_option_exercise_di`(
     business_date        DATE           COMMENT  '营业日期'
    ,account_owner_id     BIGINT         COMMENT  '客户号'
    ,org_flag             INT            COMMENT  '客户类型'
    ,money_account_status INT            COMMENT  '账户状态'
    ,money_type           VARCHAR(10)    COMMENT  '币种:USD/HKD/SAR等'
    ,market               VARCHAR(20)    COMMENT  '市场:P/SA等'
    ,trade_platform       VARCHAR(50)    COMMENT  '交易平台'
    ,asset_account_id     BIGINT         COMMENT  '证券号'
    ,exercise_id          BIGINT         COMMENT  '行权流水号'
    ,report_type          VARCHAR(20)    COMMENT  '报表期权类型'
    ,client_code          VARCHAR(300)   COMMENT  '客户号-资金号'
    ,client_name          VARCHAR(300)   COMMENT  'bss客户英文名'
    ,account_owner_status INT            COMMENT  '客户状态'
    ,stock_code           VARCHAR(100)   COMMENT  '股票代码'
    ,stock_name           VARCHAR(300)   COMMENT  '股票名称'
    ,stock_type           VARCHAR(20)    COMMENT  '股票类型'
    ,trade_date           DATE           COMMENT  '交易日期:yyyy-MM-dd'
    ,option_type          VARCHAR(10)    COMMENT  "期权类型:CALL/PUT(其余为'')"
    ,product_type         tinyint        COMMENT  "期权产品类别"
    ,transaction_type     VARCHAR(20)    COMMENT  '交易类型:assignment/sell/buy/exercise/expiration等'
    ,exercise_side        int            COMMENT  '行权方向（买卖）'
    ,expiry_date          int            COMMENT  '到日期'
    ,actual_date          int            COMMENT  '实际行权/指派/过期日期'
    ,strike_price         DECIMAL(32,9)  COMMENT  '行权价'
    ,trade_quantity       DECIMAL(32,9)  COMMENT  '数量变动'
    ,trade_price          DECIMAL(32,9)  COMMENT  '交易价格'
    ,close_price          DECIMAL(32,9)  COMMENT  '收盘价格'
    ,commission           DECIMAL(32,9)  COMMENT  '佣金'
    ,from_source_type     int            COMMENT  '幂等字段'
    ,from_source_id       bigint         COMMENT  '幂等字段'
    ,from_source_sub_id   bigint         COMMENT  '幂等字段'
    ,contract_size        int            COMMENT  '合约容量'
    ,underlying           VARCHAR(90)    COMMENT  '对标的证券对应期权代码'
    ,delivery_security_code VARCHAR(300)      COMMENT  '交割股票CODE'
    ,delivery_quantity    DECIMAL(32,9)  COMMENT  '交割股票数量'
    ,actual_strike_price  DECIMAL(32,9)  COMMENT  '实际行权价'
    ,exercise_type        VARCHAR(50)    COMMENT  '行权方式:America options(美式行权)/European options(欧式行权)'
    ,delivery_type        VARCHAR(50)    COMMENT  '交割方式:1.现金交割-Cash Delivery ,2.实物交割Physical Delivery ，3.混合交割- Mixed Delivery '
    ,settlement_date_type VARCHAR(50)    COMMENT  "结算周期类型:am/pm/''"
    ,delivery_amount      DECIMAL(32,9)  COMMENT  '交割金额'
    ,delivery_fee         DECIMAL(32,9)  COMMENT  '交割费用'
    ,delivery_fee_vat     DECIMAL(32,9)  COMMENT  '交割费用VAT'
    ,created_by           VARCHAR(50)    COMMENT  '创建人'
    ,updated_by           VARCHAR(50)    COMMENT  '更新人'
    ,created_time         DATETIME       COMMENT  '创建时间'
    ,updated_time         DATETIME       COMMENT  '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(business_date,account_owner_id,org_flag,money_account_status,money_type)
COMMENT "95号美股期权成交报表"
PARTITION BY RANGE(business_date)(
    START ("2023-09-01") END ("2025-04-10") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(business_date) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p",
    "enable_persistent_index" = 'true'
);
CREATE EXTERNAL TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_bss_report_option_exercise_di`(
     business_date        STRING         COMMENT  '营业日期'
    ,report_type          STRING         COMMENT  '报表期权类型'
    ,account_owner_id     BIGINT         COMMENT  '客户号'
    ,asset_account_id     BIGINT         COMMENT  '证券号'
    ,exercise_id          bigint         COMMENT  '行权流水号'
    ,client_code          STRING         COMMENT  '客户号-资金号'
    ,org_flag             INT            COMMENT  '客户类型'
    ,client_name          STRING         COMMENT  'bss客户英文名'
    ,account_owner_status INT            COMMENT  '客户状态'
    ,money_account_status INT            COMMENT  '账户状态'
    ,market               STRING         COMMENT  '市场:P/SA等'
    ,trade_platform       STRING         COMMENT  '交易平台'
    ,money_type           STRING         COMMENT  '币种:USD/HKD/SAR等'
    ,stock_code           STRING         COMMENT  '股票代码'
    ,stock_name           STRING         COMMENT  '股票名称'
    ,stock_type           STRING         COMMENT  '股票类型'
    ,trade_date           STRING         COMMENT  '交易日期:yyyy-MM-dd'
    ,option_type          STRING         COMMENT  "期权类型:CALL/PUT(其余为'')"
    ,product_type         STRING         COMMENT  "期权产品类别"
    ,transaction_type     STRING         COMMENT  '交易类型:assignment/sell/buy/exercise/expiration等'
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
    ,underlying           string         COMMENT  '对标的证券对应期权代码'
    ,delivery_security_code  string      COMMENT  '交割股票CODE'
    ,delivery_quantity    DECIMAL(32,9)  COMMENT  '交割股票数量'
    ,actual_strike_price  DECIMAL(32,9)  COMMENT  '实际行权价'
    ,exercise_type        string         COMMENT  '行权方式:America options(美式行权)/European options(欧式行权)'
    ,delivery_type        string         COMMENT  '交割方式:1.现金交割-Cash Delivery ,2.实物交割Physical Delivery ，3.混合交割- Mixed Delivery '
    ,settlement_date_type STRING         COMMENT  "结算周期类型:am/pm/''"
    ,delivery_amount      STRING         COMMENT  '交割金额'
    ,delivery_fee         STRING         COMMENT  '交割费用'
    ,delivery_fee_vat     STRING         COMMENT  '交割费用VAT'
    ,created_by           STRING         COMMENT  '创建人'
    ,updated_by           STRING         COMMENT  '更新人'
    ,created_time         TIMESTAMP      COMMENT  '创建时间'
    ,updated_time         TIMESTAMP      COMMENT  '更新时间'
)
COMMENT '91号报表--美股期权行权报表'
PARTITIONED BY (
`ds` STRING comment '营业日yyyy-MM-dd')
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
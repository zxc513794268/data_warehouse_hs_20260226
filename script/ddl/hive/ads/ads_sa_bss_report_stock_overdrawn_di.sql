 CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_stock_overdrawn_di`(
     `init_date`            STRING         COMMENT  '数据日期'
    ,`client_id`            STRING         COMMENT  '客户id'
    ,`fund_account`         STRING         COMMENT  '资金账号'
    ,`account_owner_id`     STRING         COMMENT  'bss客户id'
    ,`english_name`         STRING         COMMENT  '英文名'
    ,`stock_type`           STRING         COMMENT  '股票类型:stock-股票'
    ,`client_type`          STRING         COMMENT  '客户类型:C-Cash M margin Comp '
    ,`market`               STRING         COMMENT  '市场'
    ,`money_type`           STRING         COMMENT  '币种'
    ,`account_status`       STRING         COMMENT  '账户状态'
    ,`stock_code`           STRING         COMMENT  '股票代码'
    ,`stock_name_en`        STRING         COMMENT  '股票英文名称'
    ,`net_qty_on_hand`      INT            COMMENT  '可用数量'
    ,`settle_t1_share`      INT            COMMENT  '该股票的T+1 待交收数量'
    ,`settle_t2_share`      INT            COMMENT  '该股票的T+2 待交收数量'
    ,`settle_tn_share`      INT            COMMENT  '该股票的T+n 待交收数量'
    ,`quantity_on_hand`     INT            COMMENT  '已交收数量'
    ,`last_tran_date`       STRING         COMMENT  '最后交易日期'
    ,`closing_price`        DECIMAL(32,9) COMMENT  '收盘价'
    ,`net_qty_market_value` DECIMAL(32,9) COMMENT  '已交收市值'
    ,`short_sell_status`    STRING         COMMENT  '是否允许沽空:Y-是'
    ,`created_time`         timestamp      COMMENT  '创建时间'
    ,`updated_time`         timestamp      COMMENT  '更新时间'
    ,`created_by`           STRING         COMMENT  '创建人'
    ,`updated_by`           STRING         COMMENT  '更新人')
COMMENT '报表-20号'
PARTITIONED BY (
`ds` STRING)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_stock_overdrawn_di';
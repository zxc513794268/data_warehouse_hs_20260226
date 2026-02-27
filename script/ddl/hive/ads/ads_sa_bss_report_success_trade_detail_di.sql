 CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_success_trade_detail_di`(
     `init_date`                STRING         COMMENT  '跑数日期'
    ,`report_date`              BIGINT         COMMENT  '报表日
    ,`trade_date`               STRING         COMMENT  '初始化交易日期'
    ,`stock_type`               STRING         COMMENT  '资产类别 分别为股票和期权'
    ,`market`                   STRING         COMMENT  '交易清算使用市场'
    ,`client_id`                BIGINT         COMMENT  '客户id(客户编号)'
    ,`english_name`             STRING         COMMENT  '英文名'
    ,`fund_account`             STRING         COMMENT  '资金号'
    ,`adviser_code`             STRING         COMMENT  '经纪人'
    ,`broker_seat_no`           STRING         COMMENT  '券商席位号'
    ,`opp_seat_no`              STRING         COMMENT  '对手席位号'
    ,`stock_code`               STRING         COMMENT  '股票编号'
    ,`stock_name`               STRING         COMMENT  '股票名称'
    ,`entrust_bs`               BIGINT         COMMENT  '交易方向'
    ,`entrust_price`            DECIMAL(32,9) COMMENT  '委托价格'
    ,`entrust_quantity`         BIGINT         COMMENT  '委托数量'
    ,`quantity`                 BIGINT         COMMENT  '成交数量'
    ,`price`                    DECIMAL(32,9) COMMENT  '价格'
    ,`entrust_prop`             BIGINT         COMMENT  '委托类型'
    ,`entrust_way`              BIGINT         COMMENT  '委托来源'
    ,`account_executive`        STRING         COMMENT  '下单操作员'
    ,`transact_time`            STRING         COMMENT  '交易时间'
    ,`create_time`              STRING         COMMENT  '成交时间'
    ,`short_sell`               BIGINT         COMMENT  '卖空类型'
    ,`trade_platform`           BIGINT         COMMENT  '交易平台{1：港交所\;2：辉立暗盘\;3：上交所\;4：深交所\;5：ib\;6：viewtrade\;}'
    ,`order_id`                 BIGINT         COMMENT  '委托记录号'
    ,`success_entrust_id`       BIGINT         COMMENT  '成交编号'
    ,`asset_status`             BIGINT         COMMENT  '账户状态'
    ,`before_and_after_support` STRING         COMMENT  '是否支持盘前盘后Y/N'
    ,`created_by`               STRING         COMMENT  '创建人'
    ,`updated_by`               STRING         COMMENT  '更新人'
    ,`created_time`             timestamp      COMMENT  '创建时间'
    ,`updated_time`             timestamp      COMMENT  '更新时间'
)
COMMENT '成交交易明细纪录'
PARTITIONED BY (
`ds` STRING)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_success_trade_detail_di';
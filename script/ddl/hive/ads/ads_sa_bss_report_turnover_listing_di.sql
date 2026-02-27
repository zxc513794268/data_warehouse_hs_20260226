CREATE EXTERNAL TABLE sahm_ads.ads_sa_bss_report_turnover_listing_di (
  report_date                          STRING                  COMMENT '报表日期'
 ,trade_date                           STRING                  COMMENT '交易日期'
 ,market                               BIGINT                  COMMENT '市场'
 ,currency                             BIGINT                  COMMENT '币种'
 ,account_owner_id                     BIGINT                  COMMENT '客户账号'
 ,asset_account_id                     BIGINT                  COMMENT '资产账号'
 ,fund_account                         BIGINT                  COMMENT '资金账号'
 ,client_org_flag                      BIGINT                  COMMENT '客户类型'
 ,english_name                         STRING                  COMMENT '客户英文名'
 ,chinese_name                         STRING                  COMMENT '客户沙特名'
 ,account_category                     BIGINT                  COMMENT '账户类型'
 ,owner_open_date                      STRING                  COMMENT '开户日期'
 ,commission                           decimal(32,9)           COMMENT '佣金'
 ,turnover                             decimal(32,9)           COMMENT '成交量'
 ,buy_count                            BIGINT                  COMMENT '买入次数'
 ,sell_count                           BIGINT                  COMMENT '卖出次数'
 ,book_trading_limit                   decimal(32,9)           COMMENT '账面汇率交易额度'
 ,book_credit_limit                    decimal(32,9)           COMMENT '账面汇率信用额度'
 ,spot_trading_limit                   decimal(32,9)           COMMENT '即期汇率交易额度'
 ,spot_credit_limit                    decimal(32,9)           COMMENT '即期汇率信用额度'
 ,plat_trading_limit                   decimal(32,9)           COMMENT '交易所汇率交易额度'
 ,plat_credit_limit                    decimal(32,9)           COMMENT '交易所汇率信用额度'
 ,last_trade_date                      STRING                  COMMENT '最后交易日期'
 ,adviser_code                         STRING                  COMMENT '经纪人账号'
 ,create_time                          timestamp               COMMENT '创建时间'
 ,update_time                          timestamp               COMMENT '更新时间'
 ,trade_platform                       BIGINT                  COMMENT '交易平台'
 ,balance_log_date                     STRING                  COMMENT '营业日'
 )COMMENT '佣金成交信息表'
 PARTITIONED BY (
   ds string)
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
 LOCATION
   's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_turnover_listing_di';
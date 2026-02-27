CREATE EXTERNAL TABLE sahm_ads.ads_sa_bss_report_client_analysis_turnover_di (
  init_date                            STRING                  COMMENT '报表日期'
 ,calculate_month                      STRING                  COMMENT '汇总月份'
 ,calculate_date                       STRING                  COMMENT '汇总月份最后日期'
 ,fund_account                         BIGINT                  COMMENT '资金账号'
 ,account_owner_id                     BIGINT                  COMMENT '客户账号'
 ,account_type                         BIGINT                  COMMENT '账户类别'
 ,member_id                            BIGINT                  COMMENT '用户ID'
 ,current_month_turnover               decimal(32,9)           COMMENT '当月成交金额'
 ,monthly_commission                   decimal(32,9)           COMMENT '当月佣金额'
 ,pre_month_turnover                   decimal(32,9)           COMMENT '上月成交金额'
 ,current_year_turnover                decimal(32,9)           COMMENT '当年成交金额'
 ,current_year_commission              decimal(32,9)           COMMENT '当年佣金额'
 ,last_year_turnover                   decimal(32,9)           COMMENT '上年成交金额'
 ,current_balance                      decimal(32,9)           COMMENT '客户当月最后一个交易日的资金余额'
 ,english_name                         STRING                  COMMENT '客户英文名'
 ,client_type                          BIGINT                  COMMENT '客户类别'
 )COMMENT '客户成交信息表'
 PARTITIONED BY (
   ds string)
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
 LOCATION
   's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_client_analysis_turnover_di';


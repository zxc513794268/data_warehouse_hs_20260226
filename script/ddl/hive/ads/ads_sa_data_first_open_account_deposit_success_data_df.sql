CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df (
 init_date                             STRING                  COMMENT '报表日期'
 ,member_id                            STRING                  COMMENT '用户ID'
 ,reg_date                             STRING                  COMMENT '注册日期'
 ,reg_time                             STRING                  COMMENT '注册时间'
 ,login_date                           STRING                  COMMENT '登录日期'
 ,login_time                           STRING                  COMMENT '登录时间'
 ,open_date                            STRING                  COMMENT '开户日期'
 ,open_time                            STRING                  COMMENT '开户时间'
 ,deposit_date                         STRING                  COMMENT '入金时间'
 ,deposit_balance                      decimal(32,9)           COMMENT '入金金额'
 ,status                               int                     COMMENT '状态'
 )COMMENT '客户首次开户入金信息表'
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
 LOCATION
   's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_first_open_account_deposit_success_data_df';
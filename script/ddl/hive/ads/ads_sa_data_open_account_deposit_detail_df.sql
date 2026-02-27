CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_open_account_deposit_detail_df (
 init_date                             STRING                  COMMENT '报表日期'
 ,member_id                            STRING                  COMMENT '用户ID'
 ,event_type                           int                     COMMENT '事件类型: 1.进入开户首页 2.提交开户申请 3.发起入金 4.进入开户流程'
 ,occur_date                           STRING                  COMMENT '事件发生日期'
 )COMMENT '开户入金事件发生时间表'
PARTITIONED BY (
  `ds` string)
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
 LOCATION
   's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_open_account_deposit_detail_df';

CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_money_deposit_df(
    `init_date`                    STRING        COMMENT  '营业日期'
   ,`first_deposit_account`        BIGINT        COMMENT  '首次入金发起人数'
   ,`first_deposit_suss_account`   BIGINT        COMMENT  '首次入金发起成功人数'
   ,`first_deposit_suss_rate`      DECIMAL(32,9) COMMENT  '首次发起成功率（人数）'
   ,`deposit_count`                BIGINT        COMMENT  '入金发起次数'
   ,`deposit_account_count`        BIGINT        COMMENT  '入金发起人数'
   ,`deposit_suss_count`           BIGINT        COMMENT  '入金发起成功次数'
   ,`deposit_account_suss_count`   BIGINT        COMMENT  '入金发起成功人数'
   ,`deposit_suss_count_rate`      DECIMAL(32,9) COMMENT  '入金发起成功率（次数）'
   ,`deposit_suss_account_avg`     DECIMAL(32,9) COMMENT  '入金成功人数人均发起次数'
   ,`deposit_unsuss_count`         BIGINT        COMMENT  '入金发起未成功次数'
   ,`deposit_account_unsuss_count` BIGINT        COMMENT  '入金发起未成功人数'
   ,`deposit_unsuss_account_avg`   DECIMAL(32,9) COMMENT  '入金发起未成功人均次数'
   ,`created_by`                   STRING        COMMENT  '创建人'
   ,`updated_by`                   STRING        COMMENT  '更新人'
   ,`created_time`                 STRING        COMMENT  '创建时间'
   ,`updated_time`                 STRING        COMMENT  '更新时间')
COMMENT '首入金转化'
PARTITIONED BY (
`ds` STRING)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
's3://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_data_money_deposit_df';
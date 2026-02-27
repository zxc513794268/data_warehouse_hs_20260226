create external table  sahm_ods.ods_ksa_settle_exchange_rate_df ( 
`ID` string  COMMENT "None" ,
`BALANCE_LOG_DATE` string  COMMENT "None" ,
`FROM_SOURCE_ID` string  COMMENT "None" ,
`EXCHANGE_RATE_TYPE` string  COMMENT "None" ,
`ORIGIN_MONEY_TYPE` string  COMMENT "None" ,
`DEST_MONEY_TYPE` string  COMMENT "None" ,
`RATE` string  COMMENT "None" ,
`CALCULATE_METHOD` string  COMMENT "None" ,
`BEGIN_DATE` string  COMMENT "None" ,
`END_DATE` string  COMMENT "None" ,
`DATA_STATUS` string  COMMENT "None" ,
`CREATE_TIME` string  COMMENT "None" ,
`UPDATE_TIME` string  COMMENT "None" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_exchange_rate_df' 
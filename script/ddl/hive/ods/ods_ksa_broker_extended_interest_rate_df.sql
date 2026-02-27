create external table  sahm_ods.ods_ksa_broker_extended_interest_rate_df ( 
`ID` string  COMMENT "None" ,
`RATE_NAME` string  COMMENT "None" ,
`MONEY_TYPE` string  COMMENT "None" ,
`EXPANDED_DEPOSIT_INTEREST_RATE` string  COMMENT "None" ,
`INTEREST_RATE_WITHIN_MORTGAGE` string  COMMENT "None" ,
`INTEREST_RATE_WITHIN_MARKET` string  COMMENT "None" ,
`INTEREST_RATE_WITHOUT_MARKET` string  COMMENT "None" ,
`BEGIN_DATE` string  COMMENT "None" ,
`END_DATE` string  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`FLAG_BIT` string  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME` string  COMMENT "None" ,
`UPDATE_TIME` string  COMMENT "None" ,
`DELETE_FLAG` string  COMMENT "None" ,
`PENALTY_RATE` string  COMMENT "None" ,
`INTEREST_DAYS` string  COMMENT "None" ,
`RATE_CODE` string  COMMENT "None" ,
`INTEREST_RATE_TYPE` string  COMMENT "是否默认" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_broker_extended_interest_rate_df' 
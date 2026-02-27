create external table  sahm_ods.ods_ksa_broker_customer_interest_log_di ( 
`ID` string  COMMENT "None" ,
`ACCOUNT_OWNER_ID` string  COMMENT "None" ,
`MONEY_TYPE` string  COMMENT "None" ,
`AUTO_PRINCIPAL` string  COMMENT "None" ,
`AUTO_INTEREST` string  COMMENT "None" ,
`AUTO_PENALTY` string  COMMENT "None" ,
`ADJUST_PRINCIPAL` string  COMMENT "None" ,
`ADJUST_INTEREST` string  COMMENT "None" ,
`ADJUST_PENALTY` string  COMMENT "None" ,
`OPERATOR_ACCOUNT` string  COMMENT "None" ,
`ADJUST_FLAG` string  COMMENT "None" ,
`OCCUR_DATE` string  COMMENT "None" ,
`STATUS` string  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`CREATE_TIME` string  COMMENT "None" ,
`UPDATE_TIME` string  COMMENT "None" ,
`AUTO_SHORT_PENALTY` string  COMMENT "None" ,
`ADJUST_SHORT_PENALTY` string  COMMENT "None" ,
`MULTIPLIER` string  COMMENT "None" ,
`ACCOUNT_OWNER_NAME` string  COMMENT "None" ,
`ACCOUNT_CATEGORY` string  COMMENT "None" ,
`RATE_ID` string  COMMENT "None" ,
`RATE_CODE` string  COMMENT "None" ,
`INTEREST_DAYS` string  COMMENT "None" ,
`CLEAR_DATE` string  COMMENT "None" ,
`AMOUNT_IN_MORTGAGE` string  COMMENT "None" ,
`AMOUNT_IN_MARKET` string  COMMENT "None" ,
`AMOUNT_OUT_MARKET` string  COMMENT "None" ,
`PENALTY_IN_MORTGAGE` string  COMMENT "None" ,
`PENALTY_IN_MARKET` string  COMMENT "None" ,
`PENALTY_OUT_MARKET` string  COMMENT "None" ,
`RATE_NAME` string  COMMENT "None" ,
`ADJUST_BALANCE_LOG_DATE` string  COMMENT "None" ,
`NOTES` string  COMMENT "None" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "None" ,
`FLAG_BIT` string  COMMENT "None" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_broker_customer_interest_log_di' 
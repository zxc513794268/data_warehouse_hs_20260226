create external table  sahm_ods.ods_ksa_broker_money_draw_di ( 
`ID` string  COMMENT "None" ,
`ACCOUNT_OWNER_ID` string  COMMENT "None" ,
`MONEY_TYPE` string  COMMENT "None" ,
`AMOUNT` string  COMMENT "None" ,
`CLIENT_BANK_NAME` string  COMMENT "None" ,
`CLIENT_BANK_CARD_CODE` string  COMMENT "None" ,
`OUR_BANK_NAME` string  COMMENT "None" ,
`OUR_ACCOUNT_CODE_FROM_BANK` string  COMMENT "None" ,
`DESCRIPTION` string  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`FLAG_BIT` string  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME_UTC` string  COMMENT "None" ,
`UPDATE_TIME_UTC` string  COMMENT "None" ,
`TRADE_DATE` string  COMMENT "None" ,
`FROM_SOURCE_ID` string  COMMENT "None" ,
`FROM_SOURCE_TYPE` string  COMMENT "None" ,
`FROM_SOURCE_SUB_TYPE` string  COMMENT "None" ,
`OUR_BANK_ENGLISH_NAME` string  COMMENT "None" ,
`OUR_BANK_SWIFT_CODE` string  COMMENT "None" ,
`STATUS` string  COMMENT "None" ,
`EFFECTIVE_DATE` string  COMMENT "None" ,
`NOTES` string  COMMENT "None" ,
`OUR_ACCOUNT_SHORT_CODE` string  COMMENT "None" ,
`MARKET` string  COMMENT "None" ,
`OPERATOR_ID` string  COMMENT "None" ,
`OPERATOR_NAME` string  COMMENT "None" ,
`LOGIN_ID` string  COMMENT "None" ,
`USER_IP1` string  COMMENT "None" ,
`USER_IP2` string  COMMENT "None" ,
`USER_MACHINE_ID` string  COMMENT "None" ,
`USER_MACHINE_TRACE_ID` string  COMMENT "None" ,
`USER_MAC_ADDR` string  COMMENT "None" ,
`BALANCE_LOG_DATE` string  COMMENT "None" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "None" ,
`THIRD_RELATE_ID` string  COMMENT "None" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_broker_money_draw_di' 
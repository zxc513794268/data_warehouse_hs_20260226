create external table  sahm_ods.ods_ksa_broker_short_penalty_detail_di ( 
`ID` string  COMMENT "None" ,
`BALANCE_LOG_DATE` string  COMMENT "None" ,
`TRADE_DATE` string  COMMENT "None" ,
`ASSET_ACCOUNT_ID` string  COMMENT "None" ,
`ACCOUNT_OWNER_ID` string  COMMENT "None" ,
`ACCOUNT_OWNER_NAME` string  COMMENT "None" ,
`MARKET` string  COMMENT "None" ,
`SECURITY_ID` string  COMMENT "None" ,
`SECURITY_CODE` string  COMMENT "None" ,
`SECURITY_NAME` string  COMMENT "None" ,
`AUTO_SHORT_QTY` string  COMMENT "None" ,
`ADJUST_SHORT_QTY` string  COMMENT "None" ,
`AUTO_SHORT_PENALTY` string  COMMENT "None" ,
`ADJUST_SHORT_PENALTY` string  COMMENT "None" ,
`SHORT_INTEREST_RATE` string  COMMENT "None" ,
`SHORT_INTEREST_TYPE` string  COMMENT "None" ,
`INIT_SHORT_MARGIN_RATIO` string  COMMENT "None" ,
`SHORT_INTEREST_DAYS` string  COMMENT "None" ,
`STATUS` string  COMMENT "None" ,
`FLAG_BIT` string  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME_UTC` string  COMMENT "None" ,
`UPDATE_TIME_UTC` string  COMMENT "None" ,
`CLOSE_PRICE` string  COMMENT "None" ,
`FEE_BASIC` string  COMMENT "None" ,
`ADJUST_BALANCE_LOG_DATE` string  COMMENT "None" ,
`MONEY_TYPE` string  COMMENT "None" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_broker_short_penalty_detail_di' 
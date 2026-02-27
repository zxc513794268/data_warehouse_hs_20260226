create external table  sahm_ods.ods_ksa_settle_branch_holding_detail_pat_di ( 
`ID` string  COMMENT "None" ,
`TRADE_DATE` string  COMMENT "None" ,
`FROM_SOURCE_ID` string  COMMENT "None" ,
`ACCOUNT_OWNER_ID` string  COMMENT "None" ,
`ASSET_ACCOUNT_ID` string  COMMENT "None" ,
`MARKET` string  COMMENT "None" ,
`SECURITY_ID` string  COMMENT "None" ,
`SECURITY_CODE` string  COMMENT "None" ,
`SECURITY_NAME` string  COMMENT "None" ,
`CUSTODIAN_ID` string  COMMENT "None" ,
`CUSTODIAN_NAME` string  COMMENT "None" ,
`BRANCH_ID` string  COMMENT "None" ,
`BRANCH_NAME` string  COMMENT "None" ,
`REGISTER_TYPE` string  COMMENT "None" ,
`SETTLE_QUANTITY` string  COMMENT "None" ,
`SETTLE_T1_QUANTITY` string  COMMENT "None" ,
`SETTLE_T2_QUANTITY` string  COMMENT "None" ,
`SETTLE_TN_QUANTITY` string  COMMENT "None" ,
`SETTLE_OVERDUE_QUANTITY` string  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`FLAG_BIT` string  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME_UTC` string  COMMENT "None" ,
`UPDATE_TIME_UTC` string  COMMENT "None" ,
`MONEY_TYPE` string  COMMENT "None" ,
`BALANCE_LOG_DATE` string  COMMENT "None" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_branch_holding_detail_pat_di' 
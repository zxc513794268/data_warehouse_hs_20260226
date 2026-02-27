create external table  sahm_ods.ods_ksa_bssjs_account_owner_whtrate_di ( 
`ID` string  COMMENT "主键" ,
`ACCOUNT_OWNER_ID` string  COMMENT "用户账号ID" ,
`WHT_RATE` string  COMMENT "预扣税优惠税率" ,
`BEGIN_BALANCE_DATE` string  COMMENT "开始的营业日时间" ,
`END_BALANCE_DATE` string  COMMENT "结束的营业日时间" ,
`STATUS` string  COMMENT "状态" ,
`FLAG_BIT` string  COMMENT "flagBit" ,
`FEATURES` string  COMMENT "扩展" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_bssjs_account_owner_whtrate_di' 
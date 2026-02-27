create external table  sahm_ods.ods_ksa_broker_account_owner_relate_di ( 
`ID` string  COMMENT "主键id" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户ID" ,
`RELATE_ACCOUNT_OWNER_ID` string  COMMENT "关系人客户ID" ,
`RELATE_TYPE` string  COMMENT "关系人类型" ,
`STATUS` string  COMMENT "状态" ,
`REMARK` string  COMMENT "备注" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_broker_account_owner_relate_di' 
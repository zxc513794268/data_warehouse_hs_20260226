create external table  sahm_ods.ods_ksa_broker_security_basic_info_specific_df ( 
`ID` string  COMMENT "id 主键" ,
`CODE` string  COMMENT "证券编码" ,
`MARKET` string  COMMENT "市场" ,
`SECURITY_TYPE` string  COMMENT "证券类别" ,
`SPECIFIC` string  COMMENT "特殊类型" ,
`DELETED` string  COMMENT "是否删除，0-否，1-是" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "修改时间" ,
`CREATE_BY` string  COMMENT "创建人" ,
`UPDATE_BY` string  COMMENT "修改人" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_security_basic_info_specific_df' 
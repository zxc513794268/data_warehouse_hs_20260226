create external table  sahm_ods.ods_ksa_broker_fee_plan_df ( 
`ID` string  COMMENT "自增ID" ,
`PLAN_NAME` string  COMMENT "组合名称" ,
`PLAN_CODE` string  COMMENT "组合编码" ,
`FEE_PLAN_TYPE` string  COMMENT "组合类型：0未设置；1佣金；2代扣代缴；3服务费" ,
`PLAN_LEVEL` string  COMMENT "组合级别" ,
`MARKET` string  COMMENT "市场" ,
`DEFAULT_FLAG` string  COMMENT "是否为默认组合：1 默认；2非默认" ,
`BEGIN_TIME` string  COMMENT "开始时间" ,
`END_TIME` string  COMMENT "结束时间" ,
`DELETE_FLAG` string  COMMENT "是否删除：0正常；1已删除" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`SECURITY_TYPE` string  COMMENT "证券类型" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_fee_plan_df' 
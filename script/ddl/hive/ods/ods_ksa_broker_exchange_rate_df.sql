create external table  sahm_ods.ods_ksa_broker_exchange_rate_df ( 
`ID` string  COMMENT "主键id" ,
`EXCHANGE_RATE_TYPE` string  COMMENT "汇率类型" ,
`ORIGIN_MONEY_TYPE` string  COMMENT "币种类型" ,
`DEST_MONEY_TYPE` string  COMMENT "目标币种" ,
`RATE` string  COMMENT "汇率" ,
`CALCULATE_METHOD` string  COMMENT "计算方法" ,
`BEGIN_DATE` string  COMMENT "开始日期" ,
`END_DATE` string  COMMENT "结束日期" ,
`DATA_STATUS` string  COMMENT "数据状态" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_broker_exchange_rate_df' 
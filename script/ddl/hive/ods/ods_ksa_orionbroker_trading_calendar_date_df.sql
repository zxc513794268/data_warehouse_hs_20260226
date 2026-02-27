create external table  sahm_ods.ods_ksa_orionbroker_trading_calendar_date_df ( 
`id` int COMMENT "唯一标识" ,
`trading_calendar_type` int COMMENT "日历ID" ,
`natural_date` int COMMENT "日期" ,
`trading_day_type` int COMMENT "交易日类型" ,
`settlement_day_type` int COMMENT "交收日类型" ,
`is_cleared` int COMMENT "是否完成清算" ,
`create_by` string COMMENT "创建人" ,
`update_by` string COMMENT "更新人" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "更新时间" )
comment '交易日历-日期'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_orionbroker_trading_calendar_date_df' 
create external table  sahm_ods.ods_ksa_hq_history_hq_minutes_120_data_4_di ( 
`id` int COMMENT "" ,
`security_code` string COMMENT "股票代码" ,
`data_type` string COMMENT "dataType类型" ,
`kline_date` string COMMENT "交易日期" ,
`kline_time` int COMMENT "交易时分" ,
`open` string COMMENT "开盘价" ,
`high` string COMMENT "最高价" ,
`low` string COMMENT "最低价" ,
`close` string COMMENT "收盘价" ,
`pre_close` string COMMENT "昨收价" ,
`volume` string COMMENT "成交量" ,
`ext_volume` string COMMENT "额外成交量，这些成交量不算均线" ,
`turnover` string COMMENT "成交额" ,
`kline_datetime` string COMMENT "交易时间" ,
`created_date` string COMMENT "" ,
`updated_date` string COMMENT "" ,
`vwap` string COMMENT "均价" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_hq_history_hq_minutes_120_data_4_di' 
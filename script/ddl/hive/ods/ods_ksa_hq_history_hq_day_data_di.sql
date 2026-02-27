create external table  sahm_ods.ods_ksa_hq_history_hq_day_data_di ( 
`id` int COMMENT "" ,
`security_code` string COMMENT "股票代码" ,
`data_type` string COMMENT "dataType类型" ,
`kline_date` string COMMENT "交易日期" ,
`kline_time` int COMMENT "当前时间" ,
`open` string COMMENT "开盘价" ,
`high` string COMMENT "最高价" ,
`low` string COMMENT "最低价" ,
`close` string COMMENT "收盘价" ,
`pre_close` string COMMENT "昨收价" ,
`volume` string COMMENT "成交量" ,
`turnover` string COMMENT "成交额" ,
`kline_datetime` string COMMENT "当前时间" ,
`created_date` string COMMENT "" ,
`updated_date` string COMMENT "" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_hq_history_hq_day_data_di' 
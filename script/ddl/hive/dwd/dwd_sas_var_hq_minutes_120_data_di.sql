create external table  sahm_dwd.dwd_sas_var_hq_minutes_120_data_di ( 
`id` int COMMENT "" ,
`stock_code` string COMMENT "股票代码" ,
`data_type` string COMMENT "dataType类型" ,
`kline_date` string COMMENT "交易日期" ,
`kline_time` int COMMENT "交易时分" ,
`open` decimal(32,9) COMMENT "开盘价" ,
`high` decimal(32,9) COMMENT "最高价" ,
`low` decimal(32,9) COMMENT "最低价" ,
`close` decimal(32,9) COMMENT "收盘价" ,
`pre_close` decimal(32,9) COMMENT "昨收价" ,
`volume` decimal(32,9) COMMENT "成交量" ,
`ext_volume` decimal(32,9) COMMENT "额外成交量，这些成交量不算均线" ,
`turnover` decimal(32,9) COMMENT "成交额" ,
`kline_datetime` string COMMENT "交易时间" ,
`created_date` string COMMENT "" ,
`updated_date` string COMMENT "" ,
`vwap` decimal(32,9) COMMENT "均价" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_hq_minutes_120_data_di' 
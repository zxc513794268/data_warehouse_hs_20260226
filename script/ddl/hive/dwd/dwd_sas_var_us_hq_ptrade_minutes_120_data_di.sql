create external table  sahm_dwd.dwd_sas_var_us_hq_ptrade_minutes_120_data_di ( 
`id` bigint COMMENT "" ,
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
`turnover` decimal(32,9) COMMENT "成交额" ,
`kline_datetime` string COMMENT "当前时间" ,
`trade_session_type` int COMMENT "盘时类型[1:盘前, 2:盘后]" ,
`created_date` string COMMENT "" ,
`updated_date` string COMMENT "" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_us_hq_ptrade_minutes_120_data_di' 
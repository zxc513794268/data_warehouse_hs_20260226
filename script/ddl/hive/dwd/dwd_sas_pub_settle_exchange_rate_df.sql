create external table  sahm_dwd.dwd_sas_pub_settle_exchange_rate_df ( 
`ID` bigint  COMMENT "None" ,
`BALANCE_LOG_DATE` string  COMMENT "None" ,
`FROM_SOURCE_ID` int  COMMENT "None" ,
`EXCHANGE_RATE_TYPE` int  COMMENT "None" ,
`ORIGIN_MONEY_TYPE` int  COMMENT "None" ,
`DEST_MONEY_TYPE` int  COMMENT "None" ,
`RATE` decimal(32,9)  COMMENT "None" ,
`CALCULATE_METHOD` int  COMMENT "None" ,
`BEGIN_DATE` string  COMMENT "None" ,
`END_DATE` string  COMMENT "None" ,
`DATA_STATUS` int  COMMENT "None" ,
`CREATE_TIME` string  COMMENT "None" ,
`UPDATE_TIME` string  COMMENT "None" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pub_settle_exchange_rate_df' 
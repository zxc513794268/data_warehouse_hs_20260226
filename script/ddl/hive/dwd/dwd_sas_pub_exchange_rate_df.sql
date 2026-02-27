create external table  sahm_dwd.dwd_sas_pub_exchange_rate_df ( 
`ID` bigint  COMMENT "主键id" ,
`EXCHANGE_RATE_TYPE` int  COMMENT "汇率类型" ,
`ORIGIN_MONEY_TYPE` int  COMMENT "币种类型" ,
`DEST_MONEY_TYPE` int  COMMENT "目标币种" ,
`RATE` decimal(32,9)  COMMENT "汇率" ,
`CALCULATE_METHOD` int  COMMENT "计算方法" ,
`BEGIN_DATE` string  COMMENT "开始日期" ,
`END_DATE` string  COMMENT "结束日期" ,
`DATA_STATUS` int  COMMENT "数据状态" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pub_exchange_rate_df' 
create external table  sahm_dwd.dwd_sas_pub_fund_calendar_df ( 
`id` bigint COMMENT "主键" ,
`category_id` bigint COMMENT "类别" ,
`trade_date` string COMMENT "交易日期" ,
`status` int COMMENT "状态【0:非交易日、1:全日市、2:半日市】" ,
`settle_flag` int COMMENT "清结算标识【0:未清算、1:已清算】" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_time` string COMMENT "修改时间" ,
`day_cut_time` string COMMENT "日切时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '基金交易日历'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pub_fund_calendar_df' 
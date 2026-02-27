create external table  sahm_dwd.dwd_sas_pty_member_discover_action_log_di ( 
`id` int COMMENT "ID" ,
`member_id` int COMMENT "用户id" ,
`action_type` int COMMENT "操作类型" ,
`stock_code` string COMMENT "股票代码" ,
`data_type` string COMMENT "股票类型" ,
`action_date` string COMMENT "行为日期" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户discover行为记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_member_discover_action_log_di' 
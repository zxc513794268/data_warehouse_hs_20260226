create external table  sahm_dwd.dwd_sa_mkt_task_execution_log_di ( 
`id` bigint COMMENT "业务ID" ,
`mas_task_id` bigint COMMENT "营销任务ID" ,
`member_total` int COMMENT "目标用户总数" ,
`member_success_total` int COMMENT "成功发送用户总数" ,
`exec_status` int COMMENT "任务执行状态[1:待执行,2:执行中,3:执行完成,4:执行失败]" ,
`exec_start_time` string COMMENT "任务开始时间" ,
`exec_finish_time` string COMMENT "任务完成时间" ,
`error_message` string COMMENT "执行失败错误信息" ,
`ext` string COMMENT "扩展字段" ,
`remark` string COMMENT "备注" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '触达任务执行记录'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_task_execution_log_di' 
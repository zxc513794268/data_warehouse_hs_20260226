create external table  sahm_dwd.dwd_sa_pty_service_invoke_log_di ( 
`id` bigint COMMENT "" ,
`biz_type` int COMMENT "业务类型[1:参考常量类]" ,
`related_type` int COMMENT "业务子类型[参考常量类]" ,
`service_provider` int COMMENT "调用方" ,
`member_id` int COMMENT "用户id" ,
`related_id` bigint COMMENT "关联记录ID" ,
`start_time` string COMMENT "开始执行时间" ,
`status` int COMMENT "状态[1、待处理；2、处理中；3：处理成功，4：处理异常]" ,
`error_message` string COMMENT "错误信息" ,
`done_time` string COMMENT "执行完成时间" ,
`req` string COMMENT "请求信息" ,
`resp` string COMMENT "响应信息" ,
`remark` string COMMENT "备注" ,
`features` string COMMENT "次要信息" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建日期" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '服务调用表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_pty_service_invoke_log_di' 
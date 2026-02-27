create external table  sahm_dwd.dwd_sa_chn_email_message_di ( 
`id` int COMMENT "id" ,
`member_id` bigint COMMENT "用户ID" ,
`email` string COMMENT "邮箱号" ,
`copy` string COMMENT "抄送" ,
`subject` string COMMENT "主题" ,
`template_id` int COMMENT "模板ID" ,
`template_params` string COMMENT "模板参数 json 串" ,
`mask_content` string COMMENT "邮件掩码内容" ,
`src_content` string COMMENT "邮件内容" ,
`attache_path` string COMMENT "附件路径" ,
`status` int COMMENT "发送状态: 0.已删除; 1.成功; 2.失败; 3.等待发送; 4.用户已接收; 5.用户未接收; 6.黑名单用户" ,
`send_by` string COMMENT "触发发送的人员名称" ,
`biz_type` int COMMENT "业务类型" ,
`msg_task_id` int COMMENT "任务id" ,
`event_log_id` int COMMENT "触发事件id" ,
`created_date` string COMMENT "记录创建时间" ,
`updated_date` string COMMENT "记录更新时间" ,
`remark` string COMMENT "备注" ,
`member_type` int COMMENT "用户类型: 1.会员, 4.admin管理员, 5.非系统用户手机号, 6.非系统用户" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_chn_email_message_di' 
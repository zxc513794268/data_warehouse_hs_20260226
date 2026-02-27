create external table  sahm_dwd.dwd_sas_var_whatsapp_message_receipt_di ( 
`id` bigint COMMENT "自增主键" ,
`msg_field` string COMMENT "回调消息类型[messages:消息相关； message_template_status_update:消息模板更新；message_template_quality_update:模板质量更新;user_preferences:用户偏好设置]" ,
`msg_sub_field` string COMMENT "回调消息子类型:[statues:已发消息的状态变化；messages:用户回复消息等]" ,
`member_id` bigint COMMENT "用户ID" ,
`biz_type` int COMMENT "业务类型[-1:验证码, 其他见msg_biz_type]" ,
`relate_id` bigint COMMENT "关联id, sms_auth_code.id 或 msg_event_log.id 或 send_msg_task.id" ,
`msg_id` string COMMENT "WhatsApp三方消息id（发出的消息ID或用户回复的消息ID）" ,
`msg_status` string COMMENT "WhatsApp消息状态:[sent:WhatsApp服务已发出；delivered:用户端到达；read:用户端已读]" ,
`receipt_results` string COMMENT "回执消息内容全文（全存起来方便后续分析）" ,
`occur_time` string COMMENT "发生时间（取回执的time或timestamp字段转换为沙特时间）" ,
`features` string COMMENT "拓展字段" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" ,
`third_type` int COMMENT "第三方平台[14:Meta-WhatsApp,15:CM-WhatsApp]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment 'WhatsApp消息回执表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_whatsapp_message_receipt_di' 
create external table  sahm_dwd.dwd_sas_var_whatsapp_message_di ( 
`id` bigint COMMENT "自增主键" ,
`biz_type` int COMMENT "业务类型[-1:验证码, 其他见msg_biz_type]" ,
`member_type` int COMMENT "用户类型：1.系统用户，4.admin管理员，5.非系统用户手机号码，6.非系统用户" ,
`member_id` bigint COMMENT "用户ID" ,
`country_code` string COMMENT "手机区号" ,
`mobile` string COMMENT "手机号-加密" ,
`relate_id` bigint COMMENT "关联id, sms_auth_code.id 或 msg_event_log.id 或 send_msg_task.id" ,
`template_id` int COMMENT "Sahm模板ID" ,
`whatsapp_template_name` string COMMENT "WhatsApp模板名称" ,
`third_msg_id` string COMMENT "WhatsApp消息id" ,
`title` string COMMENT "标题" ,
`mask_content` string COMMENT "WhatsApp消息掩码内容" ,
`body_content` string COMMENT "WhatsApp消息源内容" ,
`buttons_content` string COMMENT "WhatsApp消息按钮" ,
`status` int COMMENT "发送状态[1:黑名单, 2:失败, 3:初始化, 4:提交成功, 5:提交失败, 6:发送中, 7:已送达, 8:已读, 9: 未送达]" ,
`error_message` string COMMENT "错误信息" ,
`remark` string COMMENT "备注" ,
`send_time` string COMMENT "发送时间" ,
`features` string COMMENT "拓展信息" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" ,
`sender_phone_number` string COMMENT "发送账号" ,
`third_type` int COMMENT "第三方平台[14:Meta-WhatsApp,15:CM-WhatsApp]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment 'WhatsApp消息发送记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_whatsapp_message_di' 
create external table  sahm_dwd.dwd_mkt_email_send_record_di ( 
`id` bigint COMMENT "自增主键" ,
`biz_type` int COMMENT "业务类型[-1:验证码, 其他见msg_biz_type]" ,
`member_id` bigint COMMENT "用户ID" ,
`comm_sub_type` int COMMENT "消息子通道类型[29:金融通知,30:金融OMS结单,31:营销推广邮件,32:客服邮件,33:平台通知邮件,34:验证码]" ,
`relate_id` bigint COMMENT "关联id, sms_auth_code.id 或 email_message的id/event_log_id/msg_task_id" ,
`email` string COMMENT "邮箱号" ,
`third_type` int COMMENT "第三方平台[4:AWS,10:MailGun,11:MicroSoft Mail]" ,
`status` int COMMENT "发送状态[0:初始化,1:调用成功,2:调用失败,3:已送达,4:已打开,5:已点击,6:退信,7:垃圾举报,8:未送达]" ,
`send_time` string COMMENT "发送时间" ,
`gateway_result` string COMMENT "供应商返回结果[Delivery, Open, Click, Complaint, Bounce, InvalidAddress, MailboxFull, OnSuppressionList, CommunicationFailure, Unknown]" ,
`feature` string COMMENT "拓展信息" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '邮件发送记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_mkt_email_send_record_di' 
create external table  sahm_dwd.dwd_sa_chn_sms_message_di ( 
`id` bigint COMMENT "id" ,
`type` int COMMENT "短信类型 [1:系统消息,2:营销消息,3:验证码,4.语音验证码]" ,
`send_type` int COMMENT "发送类型 [1:同步,2:异步]" ,
`template_id` int COMMENT "模板ID" ,
`member_id` bigint COMMENT "被发送的客户ID" ,
`country_code` string COMMENT "格式化的国际电话区号 ['0086', '0852']" ,
`mobile` string COMMENT "被发送的客户手机号" ,
`name` string COMMENT "短信模板名称" ,
`mask_content` string COMMENT "短信内容" ,
`src_content` string COMMENT "短信内容" ,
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
comment '模板短信发送记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_chn_sms_message_di' 
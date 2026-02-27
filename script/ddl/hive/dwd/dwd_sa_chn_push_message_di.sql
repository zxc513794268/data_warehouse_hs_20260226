create external table  sahm_dwd.dwd_sa_chn_push_message_di ( 
`id` int COMMENT "id" ,
`imei` string COMMENT "设备编号" ,
`push_third_type` int COMMENT "推送平台[1:APNs,2:Firebase,8:Huawei]" ,
`push_third_no` string COMMENT "推送平台标识" ,
`member_id` int COMMENT "被发送的客户ID" ,
`title` string COMMENT "push标题" ,
`content` string COMMENT "push内容" ,
`biz_type` int COMMENT "业务类型" ,
`msg_task_id` int COMMENT "消息发送计划ID" ,
`event_log_id` int COMMENT "消息事件日志ID" ,
`redirect_type` string COMMENT "跳转类型" ,
`redirect_value` string COMMENT "跳转值" ,
`status` int COMMENT "发送状态: 0.已删除; 1.成功; 2.失败; 3.等待发送; 4.用户已接收; 5.用户未接收; 6.黑名单用户" ,
`reach_status` int COMMENT "触达状态: 0.未触达; 1.已触达; 2.已读" ,
`send_time` string COMMENT "发送时间" ,
`features` string COMMENT "json格式扩展" ,
`expire_date` string COMMENT "过期时间" ,
`created_date` string COMMENT "创建时间" ,
`remark` string COMMENT "备注" ,
`member_type` int COMMENT "用户类型: 1.会员, 4.admin管理员, 5.非系统用户手机号, 6.非系统用户" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`updated_date` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment 'push发送流水表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_chn_push_message_di' 
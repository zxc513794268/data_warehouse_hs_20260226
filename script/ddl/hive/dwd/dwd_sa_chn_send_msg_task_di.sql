create external table  sahm_dwd.dwd_sa_chn_send_msg_task_di ( 
`id` int COMMENT "id" ,
`comm_type` int COMMENT "通道类型: 1.短信; 2.Andorid Push; 3.iOS Push; 4.站内信; 5.邮件" ,
`comm_sub_type` int COMMENT "通道子类型" ,
`biz_category` int COMMENT "业务分类：1-交易；2-行情；3-资讯；4-系统" ,
`task_name` string COMMENT "发送任务名称" ,
`sender_id` int COMMENT "发送人id" ,
`msg_template_id` int COMMENT "消息模版id" ,
`send_type` int COMMENT "发送模式: 1. 立即发送; 2. 定时发送" ,
`send_option` int COMMENT "发送性质: 1.通知类消息; 2.营销类消息; 3.资讯类消息" ,
`receiver_type` int COMMENT "接收人类型: 1.全部用户, 2.指定用户, 3.Excel指定用户, 4.全部入金用户, 6.全部开户用户, 9.Excel指定用户与参数" ,
`receiver_value` string COMMENT "接收人值" ,
`expect_send_time` string COMMENT "计划的发送时间" ,
`do_send_time` string COMMENT "执行的发送时间" ,
`total_count` int COMMENT "一共发送数量" ,
`success_count` int COMMENT "成功发送数量" ,
`status` int COMMENT "状态: 0.已删除; 1.已创建; 2.准备中; 3.待发送; 4.发送中; 5. 发送完成; 6. 异常; 7. 暂停; 8. 待审核; 9. 审核驳回; 10. 终止" ,
`expire_date` string COMMENT "失效时间" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "修改时间" ,
`updated_by` string COMMENT "修改人" ,
`flag_bit` int COMMENT "扩展字段" ,
`features` string COMMENT "扩展字段" ,
`member_type` int COMMENT "用户类型: 1.会员, 4.admin管理员, 5.非系统用户手机号, 6.非系统用户" ,
`activity_id` int COMMENT "关联活动" ,
`statistics` int COMMENT "是否需要统计" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment 'msg_send_plan手动设置消息发送计划'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_chn_send_msg_task_di' 
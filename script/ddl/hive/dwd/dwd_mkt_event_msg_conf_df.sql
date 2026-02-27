create external table  sahm_dwd.dwd_mkt_event_msg_conf_df ( 
`id` int COMMENT "id" ,
`code` string COMMENT "事件代码" ,
`biz_type` int COMMENT "业务类型" ,
`comm_type` int COMMENT "通道类型: 1.短信; 2.Andorid Push; 3.iOS Push; 4.站内信; 5.邮件" ,
`comm_sub_type` int COMMENT "通道子类型" ,
`biz_category` int COMMENT "业务分类：1-交易；2-行情；3-资讯；4-系统" ,
`send_option` int COMMENT "发送性质: 1.通知类消息; 2.营销类消息; 3.资讯类消息" ,
`msg_mode` int COMMENT "消息发送模式 [0:代码控制, 1:配置化]" ,
`member_type` int COMMENT "用户类型" ,
`receiver_type` int COMMENT "接收人类型" ,
`receiver_value` string COMMENT "接收人值" ,
`msg_priority` int COMMENT "消息优先级" ,
`msg_quota_code` string COMMENT "消息限流代码" ,
`plan_name` string COMMENT "计划名称" ,
`msg_template_id` int COMMENT "消息模版id" ,
`status` int COMMENT "状态: 0.禁用; 1.启用" ,
`retry` int COMMENT "重试次数" ,
`report` int COMMENT "上报类型: 0.不上报; 1.失败上传MQ; 2.全部上报MQ" ,
`script_id` bigint COMMENT "脚本id" ,
`features` string COMMENT "扩展字段" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "修改时间" ,
`updated_by` string COMMENT "修改人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '事件消息触发配置'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_mkt_event_msg_conf_df' 
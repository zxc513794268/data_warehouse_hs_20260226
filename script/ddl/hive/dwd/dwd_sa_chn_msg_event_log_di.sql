create external table  sahm_dwd.dwd_sa_chn_msg_event_log_di ( 
`id` bigint COMMENT "id" ,
`status` int COMMENT "状态: 0.已删除; 1.已创建; 2.准备中; 3.待发送; 4.发送中; 5.发送完成; 6.异常" ,
`total_count` int COMMENT "总发送人数" ,
`success_count` int COMMENT "成功发送人数" ,
`do_send_time` string COMMENT "执行发送的时间" ,
`comm_type` int COMMENT "通道类型: 1.短信; 2.Andorid Push; 3.iOS Push; 4.站内信; 5.邮件" ,
`comm_sub_type` int COMMENT "通道子类型" ,
`biz_type` int COMMENT "业务类型" ,
`send_option` int COMMENT "发送性质: 1.通知类消息; 2.营销类消息; 3.资讯类消息" ,
`msg_mode` int COMMENT "消息发送模式[0:代码控制, 1:配置流程]" ,
`event_msg_conf_id` bigint COMMENT "消息事件配置ID" ,
`redirect_type` string COMMENT "跳转类型" ,
`redirect_value` string COMMENT "跳转值" ,
`features` string COMMENT "拓展字段" ,
`created_date` string COMMENT "记录创建时间" ,
`updated_date` string COMMENT "记录更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment 'msg_trigger_event 区分自动触发型事件 记录信息'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sa_chn_msg_event_log_di' 
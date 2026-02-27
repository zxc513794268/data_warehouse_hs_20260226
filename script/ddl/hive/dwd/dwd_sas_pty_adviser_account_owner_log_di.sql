create external table  sahm_dwd.dwd_sas_pty_adviser_account_owner_log_di ( 
`id` int COMMENT "ID" ,
`CLIENT_ID` string  COMMENT "客户号",
`account_owner_id` int COMMENT "客户id" ,
`bfo_adviser_id` int COMMENT "修改前经纪人id" ,
`end_adviser_id` int COMMENT "修改后经纪人id" ,
`bfo_adviser_account` string COMMENT "修改前经纪人账号" ,
`end_adviser_account` string COMMENT "修改后经纪人账号" ,
`bfo_adviser_name` string COMMENT "修改前经纪人姓名" ,
`end_adviser_name` string COMMENT "修改后经纪人姓名" ,
`bfo_status` int COMMENT "修改前状态" ,
`end_status` int COMMENT "修改后状态" ,
`operator_id` int COMMENT "操作员id" ,
`login_id` string COMMENT "操作员登录名" ,
`operator_name` string COMMENT "操作员姓名" ,
`operator_ip1` string COMMENT "ip1" ,
`operator_ip2` string COMMENT "ip2" ,
`operator_machine_id` string COMMENT "machine_id" ,
`operator_machine_trace_id` string COMMENT "operator_machine_trace_id" ,
`operator_mac_addr` string COMMENT "operator_mac_addr" ,
`operation_date` int COMMENT "操作日" ,
`user_action_time` string COMMENT "操作时间" ,
`fromsource_type` int COMMENT "数据源类型" ,
`fromsource_id` bigint COMMENT "数据源id" ,
`from_channel_id` int COMMENT "修改渠道" ,
`notes` string COMMENT "备注" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '经纪人客户关系日志表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pty_adviser_account_owner_log_di' 
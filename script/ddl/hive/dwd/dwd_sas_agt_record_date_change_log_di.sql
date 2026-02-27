create external table  sahm_dwd.dwd_sas_agt_record_date_change_log_di ( 
`id` int COMMENT "ID" ,
`balance_log_date` int COMMENT "" ,
`log_type` int COMMENT "" ,
`before_json_content` string COMMENT "" ,
`end_json_content` string COMMENT "" ,
`remarks` string COMMENT "备注" ,
`operator_id` int COMMENT "操作员id" ,
`login_id` string COMMENT "操作员登录名" ,
`operator_name` string COMMENT "操作员姓名" ,
`operator_ip1` string COMMENT "ip1" ,
`operator_ip2` string COMMENT "ip2" ,
`operator_machine_id` string COMMENT "machine_id" ,
`operator_machine_trace_id` string COMMENT "operator_machine_trace_id" ,
`operator_mac_addr` string COMMENT "operator_mac_addr" ,
`operation_date` int COMMENT "操作日" ,
`from_source_type` int COMMENT "数据源类型" ,
`from_source_id` bigint COMMENT "数据源id" ,
`from_channel_id` int COMMENT "修改渠道" ,
`status` int COMMENT "状态 " ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '数据记录变动日志表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_record_date_change_log_di' 
create external table  sahm_dwd.dwd_sas_acc_account_apply_log_di ( 
`id` bigint COMMENT "主键" ,
`apply_id` bigint COMMENT "申请记录id" ,
`source` string COMMENT "日志来源" ,
`operator_id` bigint COMMENT "操作人id" ,
`operator_name` string COMMENT "操作人" ,
`operator_role` string COMMENT "操作人角色" ,
`code` string COMMENT "操作代码" ,
`message` string COMMENT "操作信息" ,
`features` string COMMENT "扩展字段" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '开户申请操作记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_acc_account_apply_log_di' 
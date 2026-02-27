create external table  sahm_dwd.dwd_sas_acc_account_apply_reject_di ( 
`id` int COMMENT "" ,
`log_id` int COMMENT "" ,
`apply_id` int COMMENT "" ,
`member_id` int COMMENT "" ,
`hs_no` string COMMENT "" ,
`source` string COMMENT "SA" ,
`operator` string COMMENT "日志操作者類型" ,
`operator_id` bigint COMMENT "操作人id" ,
`code` string COMMENT "操作代碼" ,
`collection_code` string COMMENT "reason_code 集合" ,
`reason_type` string COMMENT "原因类型，即所属资料步骤，对应 code_value ext 字段" ,
`reason_code` string COMMENT "原因code 对应字典集value_code" ,
`reason_desc` string COMMENT "具体原因描述" ,
`created_by` string COMMENT "" ,
`created_time` string COMMENT "" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '开户驳回原因记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_acc_account_apply_reject_di' 
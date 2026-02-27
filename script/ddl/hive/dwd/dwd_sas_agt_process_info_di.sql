create external table  sahm_dwd.dwd_sas_agt_process_info_di ( 
`id` bigint COMMENT "id[PK]" ,
`member_id` bigint COMMENT "会员id" ,
`process_type` string COMMENT "业务类型" ,
`process_desc` string COMMENT "流程信息" ,
`status` int COMMENT "状态[0待处理;1:处理中；2已完成；3已驳回;4已取消]" ,
`remark` string COMMENT "备注" ,
`operator_remark` string COMMENT "操作员备注" ,
`target_type` int COMMENT "任务目标类型" ,
`target_id` bigint COMMENT "任务目标id" ,
`latest_id` bigint COMMENT "对应任务流的最近一条记录ID" ,
`features` string COMMENT "任务备注" ,
`start_time` string COMMENT "任务开始时间" ,
`end_time` string COMMENT "任务结束时间" ,
`sell_client` int COMMENT "请求来源" ,
`sell_channel` bigint COMMENT "申请渠道" ,
`register_channel` bigint COMMENT "客户注册渠道" ,
`flag_bit` bigint COMMENT "FlagBit" ,
`flag_version` int COMMENT "FlagBit 版本" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '流程信息'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_process_info_di' 
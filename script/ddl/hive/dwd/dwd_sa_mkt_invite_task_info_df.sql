create external table  sahm_dwd.dwd_sa_mkt_invite_task_info_df ( 
`id` bigint COMMENT "业务自增Id" ,
`activity_id` bigint COMMENT "活动id" ,
`name` string COMMENT "任务名称" ,
`biz_type` int COMMENT "业务类型[1:邀请注册,2:邀请开户,3:邀请入金,4:邀请交易]" ,
`order_no` int COMMENT "排序" ,
`task_limit_config` string COMMENT "任务限制属性" ,
`status` int COMMENT "启用状态[0:禁用,1:启用]" ,
`remark` string COMMENT "备注" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`task_rule_id` int COMMENT "任务规则Id" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '邀请任务信息'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_invite_task_info_df' 
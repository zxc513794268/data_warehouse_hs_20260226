create external table  sahm_dwd.dwd_sa_mkt_member_mission_log_di ( 
`id` bigint COMMENT "业务自增ID" ,
`mission_set_id` bigint COMMENT "任务集ID" ,
`mission_id` bigint COMMENT "任务id" ,
`member_id` bigint COMMENT "用户Id" ,
`activity_id` bigint COMMENT "活动ID" ,
`qualified` int COMMENT "达标:[1:不达标,1:已达标]" ,
`qualified_time` string COMMENT "达标时间" ,
`not_qualified_code` string COMMENT "不达标原因code" ,
`achievable` int COMMENT "状态[1:可完成，0:不可完成]" ,
`is_issuable_reward` int COMMENT "能否发放奖励[0:不能发放,1:能发放]" ,
`remark` string COMMENT "备注" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户任务流水'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_member_mission_log_di' 
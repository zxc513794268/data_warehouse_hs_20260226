create external table  sahm_dwd.dwd_sa_mkt_member_invite_task_log_di ( 
`id` bigint COMMENT "业务自增Id" ,
`member_id` bigint COMMENT "用户ID" ,
`member_role_type` int COMMENT "用户角色类型[1:邀请人,2:受邀人]" ,
`activity_id` bigint COMMENT "活动id" ,
`invitation_id` bigint COMMENT "邀请关系ID" ,
`task_type` int COMMENT "任务类型[1:注册,2:开户,3:转入资产,4:交易]" ,
`task_id` bigint COMMENT "任务记录ID" ,
`qualified` int COMMENT "达标[0:不达标,1:达标]" ,
`qualified_time` string COMMENT "达标时间，不达标就没有数据" ,
`is_issuable_reward` int COMMENT "能否发放奖励[0:否,1:是]" ,
`ext` string COMMENT "扩展字段" ,
`status` int COMMENT "有效状态[0:无效,1:有效]默认为1" ,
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
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_member_invite_task_log_di' 
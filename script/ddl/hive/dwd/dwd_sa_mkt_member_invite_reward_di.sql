create external table  sahm_dwd.dwd_sa_mkt_member_invite_reward_di ( 
`id` bigint COMMENT "业务自增Id" ,
`member_id` bigint COMMENT "用户id" ,
`member_role_type` int COMMENT "用户角色类型[1:邀请人,2:受邀人]" ,
`activity_id` bigint COMMENT "活动id" ,
`invitation_id` bigint COMMENT "邀请关系ID" ,
`task_id` bigint COMMENT "邀请任务信息ID" ,
`task_log_id` bigint COMMENT "用户任务流水ID" ,
`gift_code` string COMMENT "奖励模板ID字符串;用,隔开" ,
`send_type` int COMMENT "发放方式[1:自动发放,2:手动发放]" ,
`send_status` int COMMENT "发放状态[1:待发放,2:发放中,3:已发放]" ,
`sent_time` string COMMENT "已发放时间" ,
`expire_time` string COMMENT "过期时间" ,
`cancelled` int COMMENT "作废状态[0:未作废,1:已作废]默认为0" ,
`cancelled_time` string COMMENT "作废时间" ,
`remark` string COMMENT "备注" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户邀请任务奖励'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sa_mkt_member_invite_reward_di' 
create external table  sahm_dwd.dwd_mkt_member_mission_award_df ( 
`id` bigint COMMENT "业务自增ID" ,
`member_id` bigint COMMENT "用户ID" ,
`gift_source_type` int COMMENT "奖励来源系统类型" ,
`gift_source_id` bigint COMMENT "奖励在来源系统中的id" ,
`mission_id` bigint COMMENT "任务id" ,
`mission_set_id` bigint COMMENT "任务集ID" ,
`member_mission_log_id` bigint COMMENT "用户任务流水ID" ,
`activity_id` bigint COMMENT "活动id" ,
`send_type` int COMMENT "发放方式[1:立即发放,2:手动领取,3:审核后自动发放]" ,
`audit_status` int COMMENT "审核状态[1:无需审核,2:审核中,3:审核通过,4:审核驳回]" ,
`audit_reject_reason` string COMMENT "审核驳回原因" ,
`take_status` int COMMENT "用户礼品的领取状态[1:待领取,2:已领取]" ,
`auditor` string COMMENT "审核人" ,
`audited_time` string COMMENT "审核时间" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户任务奖励'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_mkt_member_mission_award_df' 
create external table  sahm_dwd.dwd_mkt_mission_set_df ( 
`id` bigint COMMENT "业务自增ID" ,
`name` string COMMENT "任务集名称" ,
`mission_biz_type` int COMMENT "任务业务类型[1:活动任务,2:卡券任务]" ,
`status` int COMMENT "业务状态[1:草稿,2:审核中,3:待上线,4:已上线,5:已下线]" ,
`audit_status` int COMMENT "审核状态[1:未提交审核,2:待审核,3:审核通过,4:审核驳回]" ,
`is_deleted` int COMMENT "删除状态[0:未删除,1:已删除]" ,
`activity_id` bigint COMMENT "活动id" ,
`audit_reject_reason` string COMMENT "审核驳回原因" ,
`auditor` string COMMENT "审核人" ,
`audited_time` string COMMENT "审核处理时间" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '任务集'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_mkt_mission_set_df' 
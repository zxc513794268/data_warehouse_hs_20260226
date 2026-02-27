create external table  sahm_dwd.dwd_sa_mkt_call_task_item_info_df ( 
`id` int COMMENT "id" ,
`task_id` int COMMENT "任务ID" ,
`member_id` int COMMENT "用户id" ,
`sahm_id` string COMMENT "sahm Id" ,
`call_status` int COMMENT "呼叫状态[0:待呼叫,1:客户忙,未接听,2:待客户回拨,3:已完成外呼任务,4:号码无法接通]" ,
`call_detail` string COMMENT "呼叫结果记录" ,
`call_summary` string COMMENT "通话小结" ,
`call_owner` string COMMENT "呼叫负责人" ,
`last_call_time` string COMMENT "呼叫时间" ,
`status` int COMMENT "任务状态[0:未分配,1:已分配,2:已剔除]" ,
`disabled_reason` string COMMENT "剔除原因" ,
`batch_no` string COMMENT "批次号" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '呼叫任务条目表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_call_task_item_info_df' 
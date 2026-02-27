create external table  sahm_dwd.dwd_sas_agt_process_transfer_info_di ( 
`id` bigint COMMENT "id[pk]" ,
`process_id` bigint COMMENT "流程id" ,
`node_code` string COMMENT "节点代码" ,
`node_desc` string COMMENT "节点描述" ,
`step_code` string COMMENT "步骤代码" ,
`step_desc` string COMMENT "步骤描述" ,
`status` int COMMENT "事务状态[0:已派工,1:处理中,2:已完成,3:已终止,4:已改派]" ,
`process_type` string COMMENT "业务类型" ,
`target_type` int COMMENT "任务目标类型" ,
`target_id` bigint COMMENT "任务目标ID" ,
`features` string COMMENT "相关信息json" ,
`member_id` bigint COMMENT "会员id" ,
`send_by` string COMMENT "发送人" ,
`send_time` string COMMENT "发送时间" ,
`receive_by` string COMMENT "接收人" ,
`receive_role_code` string COMMENT "接收角色代码" ,
`receive_role_name` string COMMENT "接收角色名i18n" ,
`handle_by` string COMMENT "处理人" ,
`handle_time` string COMMENT "处理时间" ,
`handle_remark` string COMMENT "备注" ,
`urgency` int COMMENT "紧急程度[0普通,1紧急]" ,
`dispatch_mode` int COMMENT "派工方式[0:自动,1:手动]" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "修改时间" ,
`updated_by` string COMMENT "修改人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '任务流转表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_process_transfer_info_di' 
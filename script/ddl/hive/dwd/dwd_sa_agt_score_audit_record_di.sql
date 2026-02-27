create external table  sahm_dwd.dwd_sa_agt_score_audit_record_di ( 
`id` bigint COMMENT "主键" ,
`member_id` bigint COMMENT "用户id" ,
`name` string COMMENT "客户姓名" ,
`english_name` string COMMENT "英文名" ,
`status` int COMMENT "状态【0：作废, 1：待处理，2: 处理中, 3：已完成, 4：已驳回】" ,
`review_stage` int COMMENT "审核阶段" ,
`done_time` string COMMENT "完成时间" ,
`auditor` string COMMENT "审核人" ,
`next_audit_time` string COMMENT "下次审核时间" ,
`init_level` int COMMENT "初始风险等级,0-低风险  1-中风险 2-高风险" ,
`level` int COMMENT "等级,0-低风险  1-中风险 2-高风险" ,
`source_id` bigint COMMENT "来源id" ,
`source_type` int COMMENT "来源类型，10.开户 20.手动添加 30.job" ,
`source_sub_type` string COMMENT "评分子类型列表" ,
`score_type` int COMMENT "评分类型,1:cra/edd" ,
`ext_json` string COMMENT "扩展信息" ,
`created_date` string COMMENT "创建日期" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新日期" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '评分审核记录'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_agt_score_audit_record_di' 
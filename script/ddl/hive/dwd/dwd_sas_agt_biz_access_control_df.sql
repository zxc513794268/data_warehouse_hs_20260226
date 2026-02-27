create external table  sahm_dwd.dwd_sas_agt_biz_access_control_df ( 
`id` bigint COMMENT "记录id" ,
`member_id` int COMMENT "会员id" ,
`biz_type` string COMMENT "业务类型" ,
`control_type` int COMMENT "控制类型[0:禁止，1:允许]" ,
`status` int COMMENT "状态[0:无效，1: 有效]" ,
`remark` string COMMENT "备注" ,
`deleted` int COMMENT "是否删除 未删除:0 已删除:记录id" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '业务访问控制表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_biz_access_control_df' 
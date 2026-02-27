create external table  sahm_dwd.dwd_sas_pub_report_include_biz_code_df ( 
`id` bigint COMMENT "主键" ,
`biz_code` string COMMENT "编码" ,
`biz_code_type` int COMMENT "编码类型" ,
`biz_data_type` int COMMENT "数据类型" ,
`name_gb` string COMMENT "简体中文名称" ,
`name_gccs` string COMMENT "繁体中文名称" ,
`english_name` string COMMENT "英文名称" ,
`biz_data_category` int COMMENT "属性" ,
`status` int COMMENT "" ,
`report_no` int COMMENT "报表id" ,
`features` string COMMENT "次要字段" ,
`features_version` int COMMENT "次要字段版本" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '报表流水配置'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pub_report_include_biz_code_df' 
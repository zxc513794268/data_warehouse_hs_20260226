create external table  sahm_dwd.dwd_sas_var_bank_info_df ( 
`id` int COMMENT "" ,
`bank_type` string COMMENT "银行类型" ,
`region_code` string COMMENT "地区编码,ISO 3166-1 alpha-3编码" ,
`bank_name_en` string COMMENT "英文银行名" ,
`bank_name` string COMMENT "阿语银行名称" ,
`status` int COMMENT "状态[0无效;1启用;2禁用]" ,
`bic_code` string COMMENT "bic/swift  code,多个以半角逗号隔开" ,
`swift_code` string COMMENT "swift编码" ,
`bank_logo` string COMMENT "银行图标" ,
`features` string COMMENT "" ,
`features_version` int COMMENT "" ,
`order_no` int COMMENT "排序" ,
`created_by` string COMMENT "" ,
`created_date` string COMMENT "" ,
`updated_by` string COMMENT "" ,
`updated_date` string COMMENT "" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '标准银行'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_var_bank_info_df' 
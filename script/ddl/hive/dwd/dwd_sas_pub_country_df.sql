create external table  sahm_dwd.dwd_sas_pub_country_df ( 
`id` int COMMENT "pk" ,
`name` string COMMENT "国家英文名" ,
`name_i18n` string COMMENT "名称语言拓展字段" ,
`short_name` string COMMENT "国家英文名(简称)" ,
`alpha2_code` string COMMENT "alpha2代码" ,
`alpha3_code` string COMMENT "alpha3代码" ,
`numeric` string COMMENT "numeric数字" ,
`tel_code` string COMMENT "'格式化的国际电话区号 [''0086'', ''0852'']'" ,
`tel_code_zf` string COMMENT "电话区号" ,
`tel_code_show` int COMMENT "电话号码区号是否有效 {0: 无效, 1: 有效}" ,
`tel_number_bit` string COMMENT "电话号码位数" ,
`aml_code` string COMMENT "对应AML国家代码" ,
`display_no` int COMMENT "排序值" ,
`status` int COMMENT "状态{0: 无效, 1: 有效}" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`common_status` int COMMENT "是否常用{0: 否, 1: 是}" ,
`kh_show` int COMMENT "是否支持开户 [0: 不支持，1：支持]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '国籍管理表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pub_country_df' 
create external table  sahm_dwd.dwd_sas_var_ipo_info_attr_df ( 
`id` bigint COMMENT "表ID" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`market_type` int COMMENT "市场类型" ,
`ipo_id` bigint COMMENT "IPO表ID" ,
`attr_type` int COMMENT "属性类型[1001:公司信息]" ,
`attr_key` string COMMENT "属性" ,
`attr_value` string COMMENT "属性值" ,
`display_no` int COMMENT "排序号" ,
`status` int COMMENT "数据状态[0:无效,1:有效]" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '新股信息拓展表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_ipo_info_attr_df' 
create external table  sahm_dwd.dwd_sas_var_security_basic_info_specific_df ( 
`ID` bigint  COMMENT "id 主键" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`CODE` string  COMMENT "证券编码" ,
`MARKET` int  COMMENT "市场" ,
`STOCK_TYPE` bigint  COMMENT "证券类别" ,
`SPECIFIC` int  COMMENT "特殊类型" ,
`DELETED` int  COMMENT "是否删除，0-否，1-是" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "修改时间" ,
`CREATE_BY` string  COMMENT "创建人" ,
`UPDATE_BY` string  COMMENT "修改人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_security_basic_info_specific_df' 
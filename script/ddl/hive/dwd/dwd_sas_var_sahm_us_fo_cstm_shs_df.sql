create external table  sahm_dwd.dwd_sas_var_sahm_us_fo_cstm_shs_df ( 
`symbol_nasdaq` string COMMENT "" ,
`symbol_cqs` string COMMENT "" ,
`symbol_region` string COMMENT "" ,
`free_shares_company_in` double COMMENT "" ,
`create_time` string COMMENT "" ,
`update_time` string COMMENT "" ,
`xdbmask` bigint COMMENT "" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_var_sahm_us_fo_cstm_shs_df' 
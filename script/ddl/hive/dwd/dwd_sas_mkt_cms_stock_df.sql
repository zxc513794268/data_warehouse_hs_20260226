create external table  sahm_dwd.dwd_sas_mkt_cms_stock_df ( 
`id` int COMMENT "表ID" ,
`code` string COMMENT "股票代码" ,
`data_type` string COMMENT "股票类型" ,
`name` string COMMENT "股票名称" ,
`en_name` string COMMENT "英文名称" ,
`trade_name` string COMMENT "交易名称" ,
`trade_en_name` string COMMENT "交易英语名称" ,
`alias` string COMMENT "股票别名多个以，号分隔" ,
`filter_words` string COMMENT "过滤词汇（对关联股票进行过滤）" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_mkt_cms_stock_df' 
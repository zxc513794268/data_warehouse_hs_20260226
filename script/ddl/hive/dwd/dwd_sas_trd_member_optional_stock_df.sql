create external table  sahm_dwd.dwd_sas_trd_member_optional_stock_df ( 
`id` int COMMENT "ID" ,
`security_code` string COMMENT "股票代码(清洗后)",
`exchange_type` string COMMENT "币种",
`member_id` int COMMENT "用户id" ,
`stock_code` string COMMENT "股票代码" ,
`stock_name` string COMMENT "股票名称" ,
`stock_price` decimal(32,9) COMMENT "自选价格" ,
`order_num` int COMMENT "排序" ,
`updated_date` string COMMENT "更新时间" ,
`created_date` string COMMENT "创建时间" ,
`data_type` int COMMENT "股票类型" ,
`group_id` int COMMENT "分组id" ,
`optional_date` string COMMENT "自选时间" ,
`deleted` int COMMENT "是否已删除[0:否，大于0：是]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '记录用户自选股'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_trd_member_optional_stock_df' 
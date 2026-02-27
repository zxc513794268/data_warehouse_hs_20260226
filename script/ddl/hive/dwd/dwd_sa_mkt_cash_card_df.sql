create external table  sahm_dwd.dwd_sa_mkt_cash_card_df ( 
`id` bigint COMMENT "记录id" ,
`coupon_template_id` bigint COMMENT "卡券模板id" ,
`currency` string COMMENT "币种[SAR:沙特里亚尔, USD:美元]" ,
`amount` decimal(32,9) COMMENT "金额" ,
`deleted` int COMMENT "是否删除[0:否 1:是]" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '现金券表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_cash_card_df' 
create external table  sahm_dwd.dwd_sa_pty_mall_quote_product_i18n_df ( 
`id` bigint COMMENT "自增id" ,
`spu_id` bigint COMMENT "spu id" ,
`locale` string COMMENT "地区" ,
`name` string COMMENT "名称" ,
`description` string COMMENT "描述" ,
`purchase_desc` string COMMENT "购买说明" ,
`deleted` int COMMENT "0-正常,1-删除" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '商城商品多语言表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_pty_mall_quote_product_i18n_df' 
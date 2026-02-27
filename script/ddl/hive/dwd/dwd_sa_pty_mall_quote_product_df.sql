create external table  sahm_dwd.dwd_sa_pty_mall_quote_product_df ( 
`id` bigint COMMENT "自增id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`mall_type` int COMMENT "商店类型[1-行情商城]" ,
`market_type` int COMMENT "归属市场[1-沙股,2-美股]" ,
`quote_type` int COMMENT "行情类型" ,
`quote_permission` string COMMENT "包含的行情权限[1,2]" ,
`quote_terminal` int COMMENT "行情生效终端[0-ALL,1-APP,2-PC]" ,
`visible_status` int COMMENT "用户可见性:0-全部,1-非专业投资者,2-专业投资者" ,
`quote_image` string COMMENT "图片" ,
`mutex_quote` string COMMENT "互斥商品[e.g. 1,2]" ,
`detail_uri` string COMMENT "简介uri" ,
`display_no` int COMMENT "0-前,255-后" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '商品行情表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_pty_mall_quote_product_df' 
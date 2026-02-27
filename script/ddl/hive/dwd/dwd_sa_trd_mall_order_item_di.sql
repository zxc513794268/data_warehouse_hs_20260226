create external table  sahm_dwd.dwd_sa_trd_mall_order_item_di ( 
`id` bigint COMMENT "自增id" ,
`order_id` bigint COMMENT "订单ID" ,
`product_id` bigint COMMENT "商品ID" ,
`product_category` int COMMENT "商品分类" ,
`product_type` int COMMENT "商品类型[1-行情权限]" ,
`product_num` int COMMENT "商品数量" ,
`product_unit` int COMMENT "商品单位" ,
`pay_amount` decimal(32,9) COMMENT "支付金额" ,
`pay_currency` string COMMENT "支付币种" ,
`product_snapshot` string COMMENT "商品快照" ,
`created_by` string COMMENT "更新人" ,
`updated_by` string COMMENT "创建人" ,
`created_time` string COMMENT "更新时间" ,
`updated_time` string COMMENT "创建时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '订单项表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_trd_mall_order_item_di' 
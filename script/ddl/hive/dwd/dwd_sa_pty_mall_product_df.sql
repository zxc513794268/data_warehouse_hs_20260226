create external table  sahm_dwd.dwd_sa_pty_mall_product_df ( 
`id` bigint COMMENT "自增id" ,
`mall_type` int COMMENT "商店类型[1-行情商城]" ,
`spu_id` bigint COMMENT "Spu ID" ,
`product_type` int COMMENT "商品类型:1-行情权限" ,
`store_type` int COMMENT "商店类型[1-Apple,2-Google,3-Huawei]" ,
`store_product_id` string COMMENT "三方商品ID" ,
`image` string COMMENT "图片" ,
`stock_quantity` decimal(32,9) COMMENT "商品库存[-1:表示数量不限制]" ,
`sell_status` int COMMENT "商品状态:[0-未上架,1-已上架]" ,
`price_original` decimal(32,9) COMMENT "原价" ,
`price_selling` decimal(32,9) COMMENT "售价" ,
`price_currency` string COMMENT "币种类型:[USD,CNY,SAR]" ,
`recommend` int COMMENT "是否推荐" ,
`deleted` int COMMENT "0-正常,1-删除" ,
`display_no` int COMMENT "0-前,255-后" ,
`features` string COMMENT "json,扩展字段" ,
`features_version` int COMMENT "features字段乐观锁" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" ,
`store_group_id` string COMMENT "订阅组Id" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '商城商品表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_pty_mall_product_df' 
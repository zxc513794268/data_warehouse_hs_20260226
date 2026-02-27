create external table  sahm_ods.ods_ksa_userinfo_member_optional_stock_di ( 
`id` int COMMENT "ID" ,
`member_id` int COMMENT "用户id" ,
`stock_code` string COMMENT "股票代码" ,
`stock_name` string COMMENT "股票名称" ,
`stock_price` string COMMENT "自选价格" ,
`order_num` int COMMENT "排序" ,
`updated_date` string COMMENT "更新时间" ,
`created_date` string COMMENT "创建时间" ,
`data_type` int COMMENT "股票类型" ,
`group_id` int COMMENT "分组id" ,
`optional_date` string COMMENT "自选时间" ,
`deleted` int COMMENT "是否已删除[0:否，大于0：是]" )
comment '记录用户自选股'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_userinfo_member_optional_stock_di' 
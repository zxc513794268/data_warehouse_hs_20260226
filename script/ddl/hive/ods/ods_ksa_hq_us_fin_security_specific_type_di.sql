create external table  sahm_ods.ods_ksa_hq_us_fin_security_specific_type_di ( 
`id` int COMMENT "" ,
`inner_code` string COMMENT "证券内部编码" ,
`specific_type` string COMMENT "特定类型（如1:虚拟货币ETF）" ,
`usage_type` string COMMENT "使用方式（1:证券；2:关联证券）" ,
`created_time` string COMMENT "数据插入时间" ,
`updated_time` string COMMENT "数据更新时间" ,
`valid_flag` string COMMENT "逻辑删除标识，1:启用  0:删除" )
comment '特定股票类型关联表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_hq_us_fin_security_specific_type_di' 
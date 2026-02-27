create external table  sahm_ods.ods_ksa_orionbroker_adviser_account_owner_di ( 
`id` int COMMENT "ID" ,
`adviser_id` int COMMENT "经纪人id" ,
`account_owner_id` bigint COMMENT "" ,
`status` int COMMENT "状态" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" )
comment '经纪人客户关系表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_orionbroker_adviser_account_owner_di' 
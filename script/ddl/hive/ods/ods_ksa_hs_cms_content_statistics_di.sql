create external table  sahm_ods.ods_ksa_hs_cms_content_statistics_di ( 
`content_id` bigint COMMENT "资讯ID" ,
`uv_count` int COMMENT "uv统计数" ,
`pv_count` int COMMENT "pv统计数" ,
`shares` bigint COMMENT "分享数" ,
`exposures` bigint COMMENT "曝光数" ,
`features` string COMMENT "扩展字段 sensorsShares:神策分享数" ,
`created_date` string COMMENT "创建时间" ,
`updated_date` string COMMENT "更新时间" )
comment '资讯统计表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_hs_cms_content_statistics_di' 
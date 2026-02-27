create external table  sahm_ods.ods_ksa_sns_member_tag_di ( 
`id` int COMMENT "主键ID" ,
`member_id` int COMMENT "用户id" ,
`sahm_id` string COMMENT "sahmId" ,
`tag_code` string COMMENT "标签代码" ,
`deleted` int COMMENT "删除状态[0:未删除, 1:已删除]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" )
comment '用户标签表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_sns_member_tag_di' 
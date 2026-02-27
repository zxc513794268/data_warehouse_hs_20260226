create external table  sahm_ods.ods_ksa_hs_activity_member_sign_record_di ( 
`id` bigint COMMENT "ID" ,
`scene_code` string COMMENT "场景码" ,
`member_id` bigint COMMENT "用户ID" ,
`sign_date` string COMMENT "签到日期" ,
`created_by` string COMMENT "创建者" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新者" ,
`updated_time` string COMMENT "更新时间" )
comment '用户签到记录'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_hs_activity_member_sign_record_di' 
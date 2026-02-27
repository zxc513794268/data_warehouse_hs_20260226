create external table  sahm_ods.ods_ksa_channel_market_channel_ext_df ( 
`id` bigint COMMENT "pk[id]" ,
`channel_id` bigint COMMENT "渠道Id" ,
`owner` string COMMENT "Owner账号" ,
`promo_path_type` int COMMENT "推广路径[1-App,2-H5,3-package]" ,
`promo_goal_type` int COMMENT "推广目标[0-无,1-performance,2-branding]" ,
`media_platform` string COMMENT "媒体平台" ,
`recalc_type` int COMMENT "邀请复算[0-不参与,1-参与]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" )
comment '渠道扩张表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_channel_market_channel_ext_df' 
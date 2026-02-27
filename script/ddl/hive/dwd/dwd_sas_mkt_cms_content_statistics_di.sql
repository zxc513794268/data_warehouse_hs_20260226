create external table  sahm_dwd.dwd_sas_mkt_cms_content_statistics_di ( 
`content_id` bigint COMMENT "资讯ID" ,
`uv_count` int COMMENT "uv统计数" ,
`pv_count` int COMMENT "pv统计数" ,
`shares` bigint COMMENT "分享数" ,
`exposures` bigint COMMENT "曝光数" ,
`features` string COMMENT "扩展字段 sensorsShares:神策分享数" ,
`created_date` string COMMENT "创建时间" ,
`updated_date` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '资讯统计表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_mkt_cms_content_statistics_di' 
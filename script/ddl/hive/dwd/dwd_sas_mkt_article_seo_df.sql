create external table  sahm_dwd.dwd_sas_mkt_article_seo_df ( 
`id` int COMMENT "表ID" ,
`article_id` bigint COMMENT "文章ID" ,
`locale` int COMMENT "语言环境【1en_US，2ar_SA】" ,
`seo_title` string COMMENT "seo标题" ,
`seo_desc` string COMMENT "seo描述" ,
`seo_schema` string COMMENT "seo关键字" ,
`seo_url` string COMMENT "seo的url" ,
`feature` string COMMENT "扩展字段" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '文章SEO表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_mkt_article_seo_df' 
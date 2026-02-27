create external table  sahm_dwd.dwd_sas_mkt_cms_content_di ( 
`id` bigint COMMENT "表ID" ,
`channel_id` int COMMENT "栏目ID" ,
`content_type` int COMMENT "类型[0:文本 1:链接]" ,
`title` string COMMENT "标题" ,
`title2` string COMMENT "翻译标题" ,
`title_img` string COMMENT "标题图片" ,
`lang` string COMMENT "语言" ,
`description` string COMMENT "内容摘要" ,
`description2` string COMMENT "翻译摘要" ,
`content_img` string COMMENT "详情页头部图片" ,
`author` string COMMENT "作者" ,
`origin` string COMMENT "来源" ,
`origin_url` string COMMENT "来源的url" ,
`flag_bit` bigint COMMENT "标志位" ,
`feature` string COMMENT "扩展字段" ,
`translate_status` int COMMENT "翻译状态[0未翻译 1翻译中 2已翻译 3翻译失败]" ,
`audit_status` int COMMENT "政审状态[0未审核 1审核中 2审核通过 3审核不通过 4审核失败 5强行通过]" ,
`status` int COMMENT "状态[0:草稿1:待审核2:发布3:回收站]" ,
`released_date` string COMMENT "发布日期" ,
`released_by` string COMMENT "发布人" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '资讯内容表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_mkt_cms_content_di' 
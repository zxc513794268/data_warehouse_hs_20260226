create external table  sahm_dwd.dwd_sas_mkt_cms_stock_news_di ( 
`id` bigint COMMENT "表ID" ,
`stock_code` string COMMENT "股票代码" ,
`stock_name` string COMMENT "股票名称" ,
`data_type` string COMMENT "股票类型" ,
`content_id` bigint COMMENT "资讯ID" ,
`lang` string COMMENT "语言" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`released_date` string COMMENT "发布日期" ,
`top` int COMMENT "置顶状态，0：未置顶，1：置顶第一位，2：置顶第二位" ,
`top_begin_time` string COMMENT "置顶开始时间" ,
`top_end_time` string COMMENT "置顶结束时间" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '个股资讯表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_mkt_cms_stock_news_di' 
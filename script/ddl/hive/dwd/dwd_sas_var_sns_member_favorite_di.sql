create external table  sahm_dwd.dwd_sas_var_sns_member_favorite_di ( 
`id` bigint COMMENT "主键ID" ,
`member_id` bigint COMMENT "收藏人的会员ID" ,
`content_type` int COMMENT "内容类型[1资讯,2专栏,3投教文章,4投教课程]" ,
`content_id` string COMMENT "内容ID" ,
`content_info` string COMMENT "内容信息,release_time:内容发布时间,title_en:标题英语,title_ar:标题阿语,desc_en:描述英语,desc_ar:描述阿语,title_img_en:题图英语,title_img_ar:题图阿语,author_member_id:内容发表人的会员ID，没有为null" ,
`redirect_config` string COMMENT "跳转配置" ,
`deleted` int COMMENT "是否删除[0未删除 1已删除]" ,
`features` string COMMENT "扩展字段" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户收藏表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_sns_member_favorite_di' 
create external table  sahm_dwd.dwd_var_msg_biz_category_df ( 
`id` bigint COMMENT "主键id" ,
`name_en` string COMMENT "业务分类名称-英语" ,
`name_ar` string COMMENT "业务分类名称-阿语" ,
`pref_type` int COMMENT "消息偏好类型, 从1000开始" ,
`msg_module` string COMMENT "功能模块[education,news,promotions,others,quotes,orders,IPO,rewards,account,fund,community]" ,
`blockable_type` string COMMENT "可屏蔽消息类型. 举例: sms,email,push" ,
`display_no` int COMMENT "排序" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" ,
`type` int COMMENT "业务属性[1.营销、2.通知、3.资讯、4.结单、5.客服]" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '消息业务分类表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_var_msg_biz_category_df' 
create external table  sahm_dwd.dwd_sa_mkt_coupon_field_i18n_df ( 
`id` bigint COMMENT "主键id" ,
`biz_type` int COMMENT "业务类型[1:卡券 2:卡券使用规则记录]" ,
`biz_id` bigint COMMENT "业务id[coupon_template表记录id|member_coupon_snapshoot表记录id|rule_snapshoot表记录id]" ,
`locale` string COMMENT "语言环境[目前支持 英文:en-US 繁体中文:zh-HK 简体中文：zh-CN 阿拉伯语:ar-SA]" ,
`field_code` string COMMENT "字段code" ,
`field_value` string COMMENT "字段值" ,
`deleted` int COMMENT "是否删除 [0:否 1:是]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '语言扩展表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_coupon_field_i18n_df' 
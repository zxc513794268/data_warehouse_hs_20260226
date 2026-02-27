create external table  sahm_dwd.dwd_sas_pub_market_channel_df ( 
`id` bigint COMMENT "和member_market_channel id一致" ,
`org_id` int COMMENT "结构ID" ,
`name` string COMMENT "渠道名称" ,
`type` int COMMENT "渠道类型：[1-自然渠道, 2-非自然渠道]" ,
`code` string COMMENT "渠道码" ,
`mask_id` string COMMENT "maskId" ,
`remark` string COMMENT "备注" ,
`status` int COMMENT "1-正常,2-禁用" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" ,
`region_id` int COMMENT "地区Id" ,
`features` string COMMENT "扩展字段" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '渠道表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pub_market_channel_df' 
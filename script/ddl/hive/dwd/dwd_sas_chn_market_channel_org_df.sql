create external table  sahm_dwd.dwd_sas_chn_market_channel_org_df ( 
`id` int COMMENT "pk" ,
`region_id` int COMMENT "地区ID" ,
`parent_id` int COMMENT "上级ID" ,
`name` string COMMENT "结构名称" ,
`level` int COMMENT "层级" ,
`remark` string COMMENT "备注" ,
`status` int COMMENT "1-正常,2-禁用" ,
`display_no` int COMMENT "排序[0前255后]" ,
`deleted` int COMMENT "0-未删除，1-删除" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '结构表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_chn_market_channel_org_df' 
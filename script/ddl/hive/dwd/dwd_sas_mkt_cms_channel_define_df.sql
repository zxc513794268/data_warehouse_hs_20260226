create external table  sahm_dwd.dwd_sas_mkt_cms_channel_define_df ( 
`id` int COMMENT "表ID" ,
`channel_name` string COMMENT "栏目名称" ,
`sort` int COMMENT "排列顺序" ,
`icon` string COMMENT "图标" ,
`parent_id` int COMMENT "父级ID" ,
`channel_path` string COMMENT "栏目路径" ,
`hot_switch` int COMMENT "热门开关[0关闭 1开启]" ,
`stock_switch` int COMMENT "个股资讯开关[0关闭 1开启]" ,
`flag_bit` int COMMENT "[bit0:支持文章推荐;]" ,
`flag_version` int COMMENT "flagBit版本" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_date` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_mkt_cms_channel_define_df' 
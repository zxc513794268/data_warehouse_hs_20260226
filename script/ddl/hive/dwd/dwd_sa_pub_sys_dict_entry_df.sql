create external table  sahm_dwd.dwd_sa_pub_sys_dict_entry_df ( 
`id` int COMMENT "主键ID" ,
`entry_catalog` string COMMENT "字典分类" ,
`entry_catalog_code` string COMMENT "字典分类编码" ,
`entry_key` string COMMENT "字典项（枚举名称、变量名）" ,
`entry_value` int COMMENT "字典值（枚举值、变量值）" ,
`entry_modifiable` int COMMENT "字典项存储级别，1=Modifiable，2=Read only" ,
`entry_data_type` int COMMENT "字典项数据类型，0=int，1=String" ,
`entry_chinese_simplified` string COMMENT "字典项中文简体" ,
`entry_chinese_traditional` string COMMENT "字典项中文繁体" ,
`entry_english` string COMMENT "字典项英文" ,
`entry_sub_catalog` string COMMENT "字典项所属子分类" ,
`status` int COMMENT "删除标记：1 = 正常，-99 = 删除" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time_utc` string COMMENT "创建时间" ,
`update_time_utc` string COMMENT "修改时间" ,
`entry_local_lang` string COMMENT "字典本地语言" ,
`entry_market_code` int COMMENT "字典所属市场" ,
`entry_remarks` string COMMENT "字典备注" ,
`bitwise_flag` int COMMENT "是否按位操作多选 1true 2false" ,
`operator_id` bigint COMMENT "操作人" ,
`operator_name` string COMMENT "操作人姓名" ,
`active` int COMMENT "启用标识 1Y0N" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '字典表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_pub_sys_dict_entry_df' 
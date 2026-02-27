create external table  sahm_ods.ods_ksa_hq_general_security_definition_extend_df ( 
`fid` int COMMENT "主表的关联id" ,
`security_code` string COMMENT "" ,
`data_type` string COMMENT "" ,
`security_src_code` string COMMENT "证券源数据代码" ,
`parent_src_code` string COMMENT "证券源数据从属代码" ,
`cn_spell` string COMMENT "字母拼写全拼" ,
`cn_spell_abbr` string COMMENT "字母拼写简拼" ,
`code_alias` string COMMENT "代码别名" ,
`bond_type` int COMMENT "债券类型" ,
`common_name1` string COMMENT "常用名1" ,
`common_name2` string COMMENT "常用名2" ,
`search_text_en` string COMMENT "搜索用文本(英文)" ,
`search_text_local` string COMMENT "搜索用文本(本地)" ,
`created_time` string COMMENT "" ,
`updated_time` string COMMENT "" ,
`shariah_flag` int COMMENT "是否符合伊斯兰教义 0:不符合 1:符合, 2:不符合+不展示， 3:符合+不展示" ,
`purification` string COMMENT "Shariah净化率" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_hq_general_security_definition_extend_df' 
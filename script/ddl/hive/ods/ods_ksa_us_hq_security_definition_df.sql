create external table  sahm_ods.ods_ksa_us_hq_security_definition_df ( 
`id` int COMMENT "" ,
`security_code` string COMMENT "" ,
`market_type` int COMMENT "市场（1：纳斯达克证券市场，2：纽约证券交易所，3,：全美证券交易所）" ,
`type` string COMMENT "" ,
`is_china_biotics` int COMMENT "是否中概股" ,
`cn_name` string COMMENT "公司中文名称" ,
`en_name` string COMMENT "公司英文名称" ,
`cn_spell` string COMMENT "中文拼音" ,
`cn_spell_abbr` string COMMENT "拼音首字母" ,
`business` string COMMENT "主营业务" ,
`create_time` string COMMENT "" ,
`update_time` string COMMENT "" ,
`common_name1` string COMMENT "" ,
`common_name2` string COMMENT "" ,
`valid_status` int COMMENT "" ,
`security_status` int COMMENT "" ,
`cn_name_td` string COMMENT "" ,
`expire_date` string COMMENT "到期日期" ,
`last_transaction_date` string COMMENT "最后交易日期" ,
`listing_date` string COMMENT "上市日期" ,
`strike_price` string COMMENT "行使价" ,
`cp_flag` string COMMENT "C(认购) P(认沽)" ,
`search_text_en` string COMMENT "搜索用文本(英文)" ,
`arab_name` string COMMENT "阿拉伯语名称" ,
`search_text_arab` string COMMENT "搜索文本(阿拉伯语)" ,
`shariah_flag` int COMMENT "是否符合伊斯兰教义 0:不符合 1:符合, 2:不符合+不展示， 3:符合+不展示" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_us_hq_security_definition_df' 
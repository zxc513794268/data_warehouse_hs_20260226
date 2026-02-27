create external table  sahm_dwd.dwd_sas_var_us_security_definition_df ( 
`id` int COMMENT "" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`stock_code` string COMMENT "" ,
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
`strike_price` decimal(32,9) COMMENT "行使价" ,
`cp_flag` string COMMENT "C(认购) P(认沽)" ,
`search_text_en` string COMMENT "搜索用文本(英文)" ,
`arab_name` string COMMENT "阿拉伯语名称" ,
`search_text_arab` string COMMENT "搜索文本(阿拉伯语)" ,
`shariah_flag` int COMMENT "是否符合伊斯兰教义 0:不符合 1:符合, 2:不符合+不展示， 3:符合+不展示" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_var_us_security_definition_df' 
create external table  sahm_dwd.dwd_sas_var_sa_security_definition_df ( 
`id` int COMMENT "" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`stock_code` string COMMENT "证券代码" ,
`data_type` string COMMENT "" ,
`hq_type` int COMMENT "行情类型 1：港股 2：美股 3：A股" ,
`instrument_type` string COMMENT "金融工具类型" ,
`sub_type` string COMMENT "工具的一些子类型" ,
`market_type` string COMMENT "市场类型" ,
`name` string COMMENT "股票展示名称" ,
`name_td` string COMMENT "股票展示名称繁体" ,
`name_en` string COMMENT "股票展示名称英文" ,
`name_local` string COMMENT "股票展示名称本地名" ,
`trade_name_en` string COMMENT "交易名称(英文)" ,
`trade_name_local` string COMMENT "交易名称(本地名)" ,
`code_local` string COMMENT "本地代码" ,
`expire_date` string COMMENT "到期日" ,
`delisting_date` string COMMENT "退市日期" ,
`listing_date` string COMMENT "上市日期" ,
`lot_size` int COMMENT "每手股数" ,
`isin` string COMMENT "国际证券识别编码(ISIN编码)" ,
`valid_status` int COMMENT "是否可用 0:无效 1:有效" ,
`currency` string COMMENT "货币" ,
`created_time` string COMMENT "" ,
`updated_time` string COMMENT "" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_var_sa_security_definition_df' 
create external table  sahm_dwd.dwd_sas_trd_statement_holding_info_di ( 
`id` bigint COMMENT "主键" ,
`funds_account` string COMMENT "基金账号" ,
`account_number` string COMMENT "华盛号" ,
`statement_date` string COMMENT "结单日期" ,
`date_type` int COMMENT "结单类型[1:日,2:月]" ,
`item_code` string COMMENT "基金ISIN" ,
`item_english` string COMMENT "基金英文名称" ,
`item_chinese` string COMMENT "基金中文名称" ,
`item_chinese_tradition` string COMMENT "基金繁体名称" ,
`item_type` int COMMENT "基金类型[1:股票型基金 2:债券 3:货币 4:混合]" ,
`series` string COMMENT "基金净值系列" ,
`ccy` string COMMENT "币种" ,
`units` decimal(32,9) COMMENT "数量" ,
`close_price` decimal(32,9) COMMENT "收市价" ,
`market_value` decimal(32,9) COMMENT "市值" ,
`uncome_sell_amount` decimal(32,9) COMMENT "赎回待到账" ,
`table_id` bigint COMMENT "来源表ID" ,
`table_name` string COMMENT "来源表名字" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "修改时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "修改人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '统一结单：持仓摘要'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_trd_statement_holding_info_di' 
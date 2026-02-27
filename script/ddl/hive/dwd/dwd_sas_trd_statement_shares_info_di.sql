create external table  sahm_dwd.dwd_sas_trd_statement_shares_info_di ( 
`id` bigint COMMENT "主键" ,
`funds_account` string COMMENT "基金账号" ,
`account_number` string COMMENT "华盛号" ,
`trade_date` string COMMENT "交易日期" ,
`settlement_date` string COMMENT "结算日期" ,
`statement_date` string COMMENT "结单日期" ,
`date_type` int COMMENT "结单类型[1:日,2:月]" ,
`reference` string COMMENT "参考编号" ,
`item_code` string COMMENT "基金代码" ,
`item_english` string COMMENT "基金英文名称" ,
`item_chinese` string COMMENT "基金中文名称" ,
`item_chinese_tradition` string COMMENT "基金繁体名称" ,
`item_type` int COMMENT "基金类型[1:股票型基金 2:债券 3:货币 4:混合]" ,
`series` string COMMENT "基金净值系列" ,
`ccy` string COMMENT "币种" ,
`units` decimal(32,9) COMMENT "数量" ,
`transaction_type` int COMMENT "业务类型[1.申购；2.赎回；3.申购尾差；4.赎回尾差 5:冻结 6:解冻 7:上报 8:转换申购 9:转换赎回 10:红利再投 11:份额尾差调整 12:调仓减少冻结 13:调仓减少解冻 14:转换出冻结 15:转换出解冻 16:调仓增加 17:调仓减少 18:转换入 19:转换出 20:订单赎回扣减 21:订单驳回退还 22:调仓增加确认 23:调仓减少确认 24:转换入确认 25:转换出确认 ]" ,
`move_date_time` string COMMENT "变动时间" ,
`table_id` bigint COMMENT "来源表ID" ,
`table_name` string COMMENT "来源表名字" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`remark` string COMMENT "备注" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "修改时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "修改人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '统一结单：份额变动'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_trd_statement_shares_info_di' 
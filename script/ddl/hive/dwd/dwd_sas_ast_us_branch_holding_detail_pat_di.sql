create external table  sahm_dwd.dwd_sas_ast_us_branch_holding_detail_pat_di ( 
`ID` bigint  COMMENT "主键id" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`TRADE_DATE` string  COMMENT "交易日" ,
`FROM_SOURCE_ID` bigint  COMMENT "幂等字段" ,
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户号" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "证券号" ,
`MARKET` int  COMMENT "市场" ,
`STOCK_ID` bigint  COMMENT "证券id" ,
`STOCK_CODE` string  COMMENT "证券代码" ,
`STOCK_NAME` string  COMMENT "证券名称" ,
`CUSTODIAN_ID` bigint  COMMENT "托管商id" ,
`CUSTODIAN_NAME` string  COMMENT "托管商名字" ,
`BRANCH_ID` bigint  COMMENT "子仓id" ,
`BRANCH_NAME` string  COMMENT "子仓名称" ,
`REGISTER_TYPE` int  COMMENT "证券登记类型" ,
`SETTLE_QUANTITY` decimal(32,9)  COMMENT "已交收数量" ,
`SETTLE_T1_QUANTITY` decimal(32,9)  COMMENT "T1待交收" ,
`SETTLE_T2_QUANTITY` decimal(32,9)  COMMENT "T2待交收" ,
`SETTLE_TN_QUANTITY` decimal(32,9)  COMMENT "TN待交收" ,
`SETTLE_OVERDUE_QUANTITY` decimal(32,9)  COMMENT "逾期待交收" ,
`VERIFY_MD5` string  COMMENT "校验MD5" ,
`FLAG_BIT` bigint  COMMENT "标志位" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`STOCK_TYPE` bigint  COMMENT "证券类型" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_ast_us_branch_holding_detail_pat_di' 
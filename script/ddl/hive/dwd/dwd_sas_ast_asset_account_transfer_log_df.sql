create external table  sahm_dwd.dwd_sas_ast_asset_account_transfer_log_df ( 
`ID` bigint  COMMENT "主键id" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户ID" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "资产账号id" ,
`TRANSFER_TYPE` bigint  COMMENT "账号升降级类型" ,
`NEW_ASSET_ACCOUNT_ID` bigint  COMMENT "新的资产账号" ,
`OPERATOR_ID` bigint  COMMENT "操作员id" ,
`TRADE_PLATFORM` int  COMMENT "交易平台" ,
`FROM_SOURCE_ID` bigint  COMMENT "来源id" ,
`FROM_SOURCE_TYPE` bigint  COMMENT "来源类型" ,
`STATUS` int  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` bigint  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" ,
`TRANSFER_BIZ_TYPE` int  COMMENT "业务类型" ,
`TRADE_DATE` string  COMMENT "交易日期" ,
`PURCHASE_POWER_TYPE` int  COMMENT "购买力类型" ,
`MARKET` int  COMMENT "市场" ,
`OPERATOR_NAME` string  COMMENT "操作员名称" ,
`LOGIN_ID` string  COMMENT "登录id" ,
`OPERATOR_IP1` string  COMMENT "合规字段 ip" ,
`OPERATOR_IP2` string  COMMENT "合规字段 ip" ,
`OPERATOR_MACHINE_ID` string  COMMENT "合规字段 机器id" ,
`OPERATOR_MACHINE_TRACE_ID` string  COMMENT "合规字段 机器traceId" ,
`OPERATOR_MAC_ADDR` string  COMMENT "合规字段 网卡地址" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "资金号" ,
`NEW_BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "新资金号" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_ast_asset_account_transfer_log_df' 
create external table  sahm_dwd.dwd_sas_ast_money_balance_operation_df ( 
`ID` bigint  COMMENT "主键id" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户ID" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "资金号" ,
`MONEY_TYPE` int  COMMENT "币种类型" ,
`MARKET` int  COMMENT "市场" ,
`MONEY_HOLDING_AMOUNT` decimal(32,9)  COMMENT "已交收" ,
`SETTLE_T1_AMOUNT` decimal(32,9)  COMMENT "T+1待交收金额" ,
`SETTLE_T2_AMOUNT` decimal(32,9)  COMMENT "T+2待交收金额" ,
`OPERATION_TYPE` int  COMMENT "操作类型" ,
`REMARK` string  COMMENT "备注" ,
`ASSET_CHECK_TYPE` int  COMMENT "冲正原因" ,
`TRADE_DATE` string  COMMENT "交易日期" ,
`EFFECTIVE_DATE` int  COMMENT "生效日期" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`OUR_ACCOUNT_SHORT_CODE` string  COMMENT "公司银行记录代码" ,
`OUR_ACCOUNT_CODE_FROM_BANK` string  COMMENT "公司银行-银行卡号 银行账号" ,
`TRANSFER_BIZ_TYPE` int  COMMENT "业务类型" ,
`OTHER_BIZ_CODE` string  COMMENT "其他业务编码" ,
`BIZ_DESC` string  COMMENT "业务描述" ,
`FROM_SOURCE_ID` bigint  COMMENT "来源id" ,
`FROM_SOURCE_TYPE` bigint  COMMENT "来源类型" ,
`FROM_SOURCE_SUB_ID` bigint  COMMENT "来源子id" ,
`USER_ID` bigint  COMMENT "用户ID" ,
`USER_NAME` string  COMMENT "用户名" ,
`LOGIN_ID` string  COMMENT "登录ID" ,
`USER_IP1` string  COMMENT "用户IP地址1" ,
`USER_IP2` string  COMMENT "用户IP地址2" ,
`USER_MACHINE_ID` string  COMMENT "用户机器ID" ,
`USER_MACHINE_TRACE_ID` string  COMMENT "用户机器追踪ID" ,
`USER_MAC_ADDR` string  COMMENT "用户MAC地址" ,
`STATUS` int  COMMENT "状态" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间（UTC）" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间（UTC）" ,
`VERIFY_MD5` string  COMMENT "MD5验证码" ,
`FLAG_BIT` bigint  COMMENT "标志位" ,
`FEATURES` string  COMMENT "特征" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_ast_money_balance_operation_df' 
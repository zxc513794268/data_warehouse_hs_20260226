create external table  sahm_dwd.dwd_sas_broker_money_inflated_operation_df ( 
`ID` bigint  COMMENT "主键id" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户号" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "资金号" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`AMOUNT` decimal(32,9)  COMMENT "虚增数量" ,
`MARKET` int  COMMENT "市场" ,
`BALANCE_LOG_DATE` string  COMMENT "虚增创建的营业日" ,
`EFFECTIVE_DATE` int  COMMENT "生效日期" ,
`TRADE_DATE` string  COMMENT "冻结创建的交易日" ,
`BACK_DATE` bigint  COMMENT "自动虚减日期" ,
`USER_ID` bigint  COMMENT "用户ID" ,
`USER_NAME` string  COMMENT "用户名" ,
`LOGIN_ID` string  COMMENT "登录ID" ,
`NEED_ADD` int  COMMENT "虚增类型 1-普通虚减 2-虚减转加钱" ,
`OUR_ACCOUNT_SHORT_CODE` string  COMMENT "公司银行账户简码" ,
`OUR_ACCOUNT_CODE_FROM_BANK` string  COMMENT "公司银行账户" ,
`REMARK` string  COMMENT "备注" ,
`TRANSFER_BIZ_TYPE` int  COMMENT "创建虚增时使用的流水类型" ,
`BIZ_DESC` string  COMMENT "业务描述" ,
`BIZ_CODE` string  COMMENT "业务代码" ,
`OTHER_TRANSFER_BIZ_TYPE` string  COMMENT "其他业务类型" ,
`OTHER_BIZ_DESC` string  COMMENT "其他业务描述" ,
`OTHER_BIZ_CODE` string  COMMENT "其他业务代码" ,
`FLAG_BIT` bigint  COMMENT "标志位" ,
`FEATURES` string  COMMENT "特征" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间（UTC）" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间（UTC）" ,
`STATUS` int  COMMENT "状态 1-冻结 2-已虚减 -99-删除" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_broker_money_inflated_operation_df' 
create external table  sahm_dwd.dwd_sas_ast_asset_money_balance_pat_di ( 
`ID` bigint  COMMENT "主键id" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`CURRENCY` string  COMMENT "币种",
`FROM_SOURCE_ID` bigint  COMMENT "None" ,
`ACCOUNT_OWNER_ID` bigint  COMMENT "外键：AccountOwner的主键ID" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`MONEY_CURRENT_BALANCE` decimal(32,9)  COMMENT "当前余额" ,
`MONEY_OUT_FREEZE_AMOUNT` decimal(32,9)  COMMENT "交易冻结" ,
`LAW_FREEZE_ASSET_BALANCE` decimal(32,9)  COMMENT "法务冻结" ,
`OTHER_FREEZE_ASSET_BALANCE` decimal(32,9)  COMMENT "其他非交易冻结" ,
`MONEY_OUT_TODAY` decimal(32,9)  COMMENT "今日买入股票出帐累计" ,
`MONEY_IN_TODAY` decimal(32,9)  COMMENT "今日卖出股票入账累计" ,
`PENALTY` decimal(32,9)  COMMENT "罚息" ,
`INFLATED_AMOUNT` decimal(32,9)  COMMENT "虚增金额" ,
`VERIFY_MD5` string  COMMENT "资金账户有效签名串" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`CREDIT_LIMIT` decimal(32,9)  COMMENT "透支限额" ,
`MARGIN_LIMIT` decimal(32,9)  COMMENT "融资限额" ,
`CREDIT_LIMIT_EXPIRY_DATE` int  COMMENT "透支限额过期" ,
`MARGIN_LIMIT_EXPIRY_DATE` int  COMMENT "融资限额过期" ,
`NEED_SETTLE_IN_FROM_PARTY` decimal(32,9)  COMMENT "未交收金额" ,
`MONEY_HOLDING_BALANCE` decimal(32,9)  COMMENT "已交收金额" ,
`COST_FEE_TODAY` decimal(32,9)  COMMENT "当日总手续费用" ,
`INTEREST_RATE_ID` bigint  COMMENT "利率ID" ,
`SETTLE_T1_AMOUNT` decimal(32,9)  COMMENT "T+1待交收金额" ,
`SETTLE_T2_AMOUNT` decimal(32,9)  COMMENT "T+2待交收金额" ,
`TRADE_NETTING_AMOUNT` decimal(32,9)  COMMENT "交易轧差" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`SHORT_PENALTY` decimal(32,9)  COMMENT "沽空罚息" ,
`CLEARING_CURRENT_BALANCE` decimal(32,9)  COMMENT "清算后当前余额" ,
`THIRD_PARTY_BUY_POWER` decimal(32,9)  COMMENT "第三方购买力" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "资金ID" ,
`MARGIN_TYPE` int  COMMENT "融资类型" ,
`MARGIN_TRADE_LIMIT` decimal(32,9)  COMMENT "融资交易额度" ,
`MARGIN_CONTRACT_ID` bigint  COMMENT "融资合约编号" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_ast_asset_money_balance_pat_di' 
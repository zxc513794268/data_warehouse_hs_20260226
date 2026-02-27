create external table  sahm_ods.ods_ksa_settle_asset_money_balance_pat_di ( 
`ID` string  COMMENT "主键id" ,
`FROM_SOURCE_ID` string  COMMENT "None" ,
`ACCOUNT_OWNER_ID` string  COMMENT "外键：AccountOwner的主键ID" ,
`MONEY_TYPE` string  COMMENT "币种" ,
`MONEY_CURRENT_BALANCE` string  COMMENT "当前余额" ,
`MONEY_OUT_FREEZE_AMOUNT` string  COMMENT "交易冻结" ,
`LAW_FREEZE_ASSET_BALANCE` string  COMMENT "法务冻结" ,
`OTHER_FREEZE_ASSET_BALANCE` string  COMMENT "其他非交易冻结" ,
`MONEY_OUT_TODAY` string  COMMENT "今日买入股票出帐累计" ,
`MONEY_IN_TODAY` string  COMMENT "今日卖出股票入账累计" ,
`PENALTY` string  COMMENT "罚息" ,
`INFLATED_AMOUNT` string  COMMENT "虚增金额" ,
`VERIFY_MD5` string  COMMENT "资金账户有效签名串" ,
`FLAG_BIT` string  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`CREDIT_LIMIT` string  COMMENT "透支限额" ,
`MARGIN_LIMIT` string  COMMENT "融资限额" ,
`CREDIT_LIMIT_EXPIRY_DATE` string  COMMENT "透支限额过期" ,
`MARGIN_LIMIT_EXPIRY_DATE` string  COMMENT "融资限额过期" ,
`NEED_SETTLE_IN_FROM_PARTY` string  COMMENT "未交收金额" ,
`MONEY_HOLDING_BALANCE` string  COMMENT "已交收金额" ,
`COST_FEE_TODAY` string  COMMENT "当日总手续费用" ,
`INTEREST_RATE_ID` string  COMMENT "利率ID" ,
`SETTLE_T1_AMOUNT` string  COMMENT "T+1待交收金额" ,
`SETTLE_T2_AMOUNT` string  COMMENT "T+2待交收金额" ,
`TRADE_NETTING_AMOUNT` string  COMMENT "交易轧差" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`SHORT_PENALTY` string  COMMENT "沽空罚息" ,
`CLEARING_CURRENT_BALANCE` string  COMMENT "清算后当前余额" ,
`THIRD_PARTY_BUY_POWER` string  COMMENT "第三方购买力" ,
`BASE_MONEY_ACCOUNT_ID` string  COMMENT "资金ID" ,
`MARGIN_TYPE` string  COMMENT "融资类型" ,
`MARGIN_TRADE_LIMIT` string  COMMENT "融资交易额度" ,
`MARGIN_CONTRACT_ID` string  COMMENT "融资合约编号" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_asset_money_balance_pat_di' 
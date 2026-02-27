create external table  sahm_ods.ods_ksa_settle_all_branch_holding_detail_pat_di ( 
`ID` string  COMMENT "数据id" ,
`TRADE_DATE` string  COMMENT "交易日期" ,
`FROM_SOURCE_ID` string  COMMENT "主表ID" ,
`ACCOUNT_OWNER_ID` string  COMMENT "客户id" ,
`ASSET_ACCOUNT_ID` string  COMMENT "资产id" ,
`MARKET` string  COMMENT "市场" ,
`SECURITY_ID` string  COMMENT "股票ID" ,
`SECURITY_CODE` string  COMMENT "股票代码" ,
`SECURITY_NAME` string  COMMENT "股票名称" ,
`CUSTODIAN_ID` string  COMMENT "托管商ID" ,
`CUSTODIAN_NAME` string  COMMENT "托管商名称" ,
`BRANCH_ID` string  COMMENT "子仓ID" ,
`BRANCH_NAME` string  COMMENT "子仓名称" ,
`REGISTER_TYPE` string  COMMENT "1:street; 2:nominee; 3:own" ,
`SETTLE_QUANTITY` string  COMMENT "交收数量" ,
`SETTLE_T1_QUANTITY` string  COMMENT "T+1交收数量" ,
`SETTLE_T2_QUANTITY` string  COMMENT "T+2交收数量" ,
`SETTLE_TN_QUANTITY` string  COMMENT "T+n交收数量" ,
`SETTLE_OVERDUE_QUANTITY` string  COMMENT "逾期未交收数量" ,
`VERIFY_MD5` string  COMMENT "有效签名串" ,
`FLAG_BIT` string  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`MONEY_TYPE` string  COMMENT "币种" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_settle_all_branch_holding_detail_pat_di' 
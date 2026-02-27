create external table  sahm_dwd.dwd_sas_ast_us_branch_detail_holding_log_di ( 
`ID` bigint  COMMENT "数据id" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户id" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "资产id" ,
`MARKET` int  COMMENT "市场" ,
`STOCK_ID` bigint  COMMENT "股票ID" ,
`STOCK_CODE` string  COMMENT "股票代码" ,
`STOCK_NAME` string  COMMENT "股票名称" ,
`CUSTODIAN_ID` bigint  COMMENT "托管商ID" ,
`CUSTODIAN_NAME` string  COMMENT "托管商名称" ,
`BRANCH_ID` bigint  COMMENT "子仓ID" ,
`BRANCH_NAME` string  COMMENT "子仓名称" ,
`REGISTER_TYPE` int  COMMENT "登记类型：1 street，2 nominee，3 own" ,
`SETTLE_QUANTITY` decimal(32,9)  COMMENT "交收数量" ,
`SETTLE_T1_QUANTITY` decimal(32,9)  COMMENT "T+1交收数量" ,
`SETTLE_T2_QUANTITY` decimal(32,9)  COMMENT "T+2交收数量" ,
`SETTLE_TN_QUANTITY` decimal(32,9)  COMMENT "T+n交收数量" ,
`SETTLE_OVERDUE_QUANTITY` decimal(32,9)  COMMENT "逾期未交收数量" ,
`END_SETTLE_QUANTITY` decimal(32,9)  COMMENT "交收数量" ,
`END_SETTLE_T1_QUANTITY` decimal(32,9)  COMMENT "T+1交收数量" ,
`END_SETTLE_T2_QUANTITY` decimal(32,9)  COMMENT "T+2交收数量" ,
`END_SETTLE_TN_QUANTITY` decimal(32,9)  COMMENT "T+n交收数量" ,
`END_SETTLE_OVERDUE_QUANTITY` decimal(32,9)  COMMENT "逾期未交收数量" ,
`TRANSFER_BIZ_TYPE` int  COMMENT "交易业务类型 " ,
`FROM_SOURCE_SUB_ID` bigint  COMMENT "资金变动方向" ,
`FROM_SOURCE_ID` bigint  COMMENT "来源业务数据id" ,
`FROM_SOURCE_TYPE` int  COMMENT "来源业务数据类型dataType" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`BRANCH_DETAIL_HOLDING_ID` bigint  COMMENT "持仓明细id" ,
`OPERATOR_ID` bigint  COMMENT "操作员ID" ,
`OPERATOR_NAME` string  COMMENT "操作员姓名" ,
`LOGIN_ID` string  COMMENT "操作员登录帐号" ,
`TRADE_DATE` string  COMMENT "交易日" ,
`STATUS` int  COMMENT "流水状态默认为normal=1,delete =-99" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`EFFECTIVE_DATE` int  COMMENT "生效日期" ,
`BIZ_DESC` string  COMMENT "业务描述" ,
`OTHER_BIZ_CODE` string  COMMENT "其他业务描述" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_ast_us_branch_detail_holding_log_di' 
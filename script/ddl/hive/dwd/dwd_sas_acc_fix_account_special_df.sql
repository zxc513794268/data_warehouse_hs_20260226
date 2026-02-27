create external table  sahm_dwd.dwd_sas_acc_fix_account_special_df ( 
`ID` bigint  COMMENT "主键" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`MARKET` int  COMMENT "市场" ,
`ACCOUNT_NUMBER` string  COMMENT "账号编码" ,
`ACCOUNT_NAME` string  COMMENT "账号名称" ,
`USER_NAME` string  COMMENT "用户名称" ,
`ACCOUNT_PROPERTIES` int  COMMENT "报盘账户属性（是否报到主站）" ,
`ACCOUNT_CATEGORY` int  COMMENT "账户类型" ,
`WHT_RATE` decimal(32,9)  COMMENT "预扣税优惠税率" ,
`MAPPING_ACCOUNT` string  COMMENT "映射主站账号" ,
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户号" ,
`BASE_MONEY_ACCOUNT_ID` bigint  COMMENT "资金号" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "证券号" ,
`STOCK_TYPE` bigint  COMMENT "证券类型" ,
`STOCK_CODE` string  COMMENT "证券编码" ,
`SIDE` int  COMMENT "交易方向" ,
`OPTION_CALL_SIDE` int  COMMENT "期权call方向" ,
`OPTION_PUT_SIDE` int  COMMENT "期权put方向" ,
`CUSTODIAN_ID` bigint  COMMENT "托管商id" ,
`BRANCH_ID` bigint  COMMENT "子仓id" ,
`STATUS` int  COMMENT "状态" ,
`FLAG_BIT` bigint  COMMENT "None" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_BY` string  COMMENT "创建人" ,
`UPDATE_BY` string  COMMENT "更新人" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" ,
`VERIFY_MD5` string  COMMENT "验证md5" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_acc_fix_account_special_df' 
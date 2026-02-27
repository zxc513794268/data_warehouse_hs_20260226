create external table  sahm_dwd.dwd_sas_acc_base_money_account_di ( 
`ID` bigint  COMMENT "数据ID" ,
`CLIENT_ID` string  COMMENT "客户号",
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户ID" ,
`PRIORITY_LEVEL` int  COMMENT "主副标记" ,
`VERIFY_MD5` string  COMMENT "签名串" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`MONEY_ACCOUNT_TYPE` bigint  COMMENT "账户属性" ,
`MONEY_ACCOUNT_NAME` string  COMMENT "账号名称" ,
`MONEY_ACCOUNT_CATEGORY` bigint  COMMENT "账户类别" ,
`ACCOUNT_LIMIT_FLAG` bigint  COMMENT "账户限制" ,
`MONEY_ACCOUNT_STATUS` int  COMMENT "账户状态" ,
`ACCOUNT_ASSET_LEVEL` int  COMMENT "资产级别" ,
`OPEN_DATE` int  COMMENT "开户资金号日期" ,
`CLOSE_DATE` int  COMMENT "注销资金号日期" ,
`REMARKS` string  COMMENT "备注" ,
`ACCOUNT_MARKED_FLAG` bigint  COMMENT "客户标识" ,
`NEW_BASE_MONEY_ID` bigint  COMMENT "升降级后新的资金号ID" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_acc_base_money_account_di' 
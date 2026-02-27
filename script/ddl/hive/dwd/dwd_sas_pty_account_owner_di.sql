create external table  sahm_dwd.dwd_sas_pty_account_owner_di ( 
`ID` bigint  COMMENT "主键" ,
`ACCOUNT_OWNER_NAME` string  COMMENT "客户名" ,
`BRANCH_CODE` int  COMMENT "分支代码" ,
`GENDER` int  COMMENT "客户性别" ,
`NATIONALITY` string  COMMENT "国籍" ,
`FOREIGN_FLAG` int  COMMENT "境外标志" ,
`IDENTIFICATION_TYPE` int  COMMENT "证件类别" ,
`IDENTIFICATION_CODE` string  COMMENT "证件号码" ,
`RISK_LEVEL_FLAG` int  COMMENT "风险级别" ,
`ACCOUNT_OWNER_STATUS` int  COMMENT "客户状态" ,
`LOCAL_AREA_CODE` string  COMMENT "行政区划分代码" ,
`ORG_FLAG` int  COMMENT "客户类别" ,
`TRADING_SYSTEM` string  COMMENT "交易系统" ,
`VERIFY_MD5` string  COMMENT "客户有效签名串" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展son数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`ENSURE_PWD_VALID` int  COMMENT "启用交易确认密码的委托方式" ,
`CREDIT_RATIO` decimal(32,9)  COMMENT "信用比率" ,
`PASSWORD_DIGEST` string  COMMENT "密码摘要" ,
`PASSWORD_SALT` string  COMMENT "个人盐" ,
`FROM_SOURCE_TYPE` bigint  COMMENT "用户数据来源" ,
`FROM_SOURCE_ID` bigint  COMMENT "用户标识" ,
`ID_BEGIN_DATE` bigint  COMMENT "证件结束日期" ,
`ID_END_DATE` bigint  COMMENT "证件开始日期" ,
`ACCOUNT_OPEN_DATE` bigint  COMMENT "开户日期" ,
`ACCOUNT_CLOSE_DATE` bigint  COMMENT "销户日期" ,
`STATEMENT_CATEGORY` int  COMMENT "结算方式" ,
`ACCOUNT_LEVEL` int  COMMENT "客户级别" ,
`ACCOUNT_CATEGORY_FLAG` int  COMMENT "客户标识" ,
`RISK_RATIO` decimal(32,9)  COMMENT "风控比率" ,
`ACCOUNT_CREDIT_RATIO` decimal(32,9)  COMMENT "个人信用比率" ,
`QUERY_TOKEN` string  COMMENT "app端免密查询资产配对码" ,
`WHT_RATE` decimal(32,9)  COMMENT "预扣税优惠税率" ,
`PURCHASE_POWER_FLAG` bigint  COMMENT "统一购买力标识" ,
`UNITED_CREDIT_LIMIT` decimal(32,9)  COMMENT "统一透支额度" ,
`UNITED_MARGIN_LIMIT` decimal(32,9)  COMMENT "统一融资额度" ,
`CN_MARGIN_LIMIT` decimal(32,9)  COMMENT "中华通限额" ,
`UNITED_CREDIT_LIMIT_EXPDATE` int  COMMENT "统一透支额度到期日期" ,
`UNITED_MARGIN_LIMIT_EXPDATE` int  COMMENT "统一融资额度到期日期" ,
`FAIL_LOGIN_COUNT` int  COMMENT "登录失败次数" ,
`LAST_FAIL_TIME` string  COMMENT "最后一次登录失败的时间" ,
`THIRD_ACCOUNT_NO` string  COMMENT "第三方账号NO" ,
`ENCRYPTED` bigint  COMMENT "数据加密标识 0:未加密;非0:加密" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pty_account_owner_di' 
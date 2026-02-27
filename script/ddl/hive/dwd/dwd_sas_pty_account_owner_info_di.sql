create external table  sahm_dwd.dwd_sas_pty_account_owner_info_di ( 
`ID` bigint  COMMENT "主键" ,
`CLIENT_ID` string  COMMENT "客户号",
`ACCOUNT_OWNER_ID` bigint  COMMENT "AccountOwner的主键Id" ,
`BRANCH_CODE` int  COMMENT "分支代码" ,
`BIRTHDAY` bigint  COMMENT "客户出生日期" ,
`NATIVE_PLACE` string  COMMENT "籍贯" ,
`CONFIRM_DATE` bigint  COMMENT "回访日期" ,
`ENGLISH_NAME` string  COMMENT "英文名" ,
`ZIP_CODE` string  COMMENT "邮政编码" ,
`TEMPLATE_NO` string  COMMENT "城市编号" ,
`TELEPHONE` string  COMMENT "固定电话" ,
`MOBILE_PHONE` string  COMMENT "手机号码" ,
`EMAIL` string  COMMENT "电子邮箱" ,
`ID_CARD_ADDRESS` string  COMMENT "身份证地址" ,
`INCOME_YEAR` string  COMMENT "年收入" ,
`STATEMENT_NOTE_CYCLE` int  COMMENT "账单寄送选择" ,
`RISK_FLAG` int  COMMENT "风险要素信息" ,
`COMPANY_NAME` string  COMMENT "公司名称" ,
`OFFICE_ADDRESS` string  COMMENT "办公地址" ,
`OFFICE_ZIPCODE` string  COMMENT "办公邮编" ,
`INTERNAL_REMARK` string  COMMENT "备注" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` bigint  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`INVESTOR_ID_FROM_BROKER` bigint  COMMENT "bcan号" ,
`FIRST_ENGLISH_NAME` string  COMMENT "first_english_name" ,
`MIDDLE_ENGLISH_NAME` string  COMMENT "middle_english_name" ,
`LAST_ENGLISH_NAME` string  COMMENT "last_english_name" ,
`CHINESE_NAME` string  COMMENT "chinese_name" ,
`IDENTIFICATION_COUNTRY_CODE` string  COMMENT "身份证件的国家代码" ,
`INVESTOR_ID_FROM_BROKER_STATUS` int  COMMENT "bcan的状态 参见InvestorIdFromBrokerStatusConstant 0 初始值 1 已分配bcan 2" ,
`BCAN_AGREE` int  COMMENT "客户是否同意BCAN" ,
`TTEP_FIRM_ID` bigint  COMMENT "该账号所属TTEP参与者的编号" ,
`PHONE_AREA_CODE` string  COMMENT "手机区号" ,
`ENCRYPTED` bigint  COMMENT "数据加密标识 0:未加密;非0:加密" ,
`BIRTH_DATE` string  COMMENT "出生日期" ,
`SHARIAH_TYPE` int  COMMENT "Shariah客户类型" ,
`PI_FLAG` int  COMMENT "pl flag" ,
`VAT_NUMBER` string  COMMENT " 沙特企业增值税号码" ,
`ADDITIONAL_ID` string  COMMENT "沙特企业Additional Id" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pty_account_owner_info_di' 
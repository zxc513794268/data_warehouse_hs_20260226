create external table  sahm_dwd.dwd_sas_agt_extended_interest_rate_di ( 
`ID` bigint  COMMENT "None" ,
`CURRENCY` string  COMMENT "币种",
`RATE_NAME` string  COMMENT "None" ,
`MONEY_TYPE` int  COMMENT "None" ,
`EXPANDED_DEPOSIT_INTEREST_RATE` decimal(32,9)  COMMENT "None" ,
`INTEREST_RATE_WITHIN_MORTGAGE` decimal(32,9)  COMMENT "None" ,
`INTEREST_RATE_WITHIN_MARKET` decimal(32,9)  COMMENT "None" ,
`INTEREST_RATE_WITHOUT_MARKET` decimal(32,9)  COMMENT "None" ,
`BEGIN_DATE` string  COMMENT "None" ,
`END_DATE` string  COMMENT "None" ,
`VERIFY_MD5` string  COMMENT "None" ,
`FLAG_BIT` bigint  COMMENT "None" ,
`FEATURES` string  COMMENT "None" ,
`CREATE_TIME` string  COMMENT "None" ,
`UPDATE_TIME` string  COMMENT "None" ,
`DELETE_FLAG` int  COMMENT "None" ,
`PENALTY_RATE` decimal(32,9)  COMMENT "None" ,
`INTEREST_DAYS` int  COMMENT "None" ,
`RATE_CODE` string  COMMENT "None" ,
`INTEREST_RATE_TYPE` decimal(32,9)  COMMENT "是否默认" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_extended_interest_rate_di' 
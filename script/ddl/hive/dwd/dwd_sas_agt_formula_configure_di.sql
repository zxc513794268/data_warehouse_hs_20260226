create external table  sahm_dwd.dwd_sas_agt_formula_configure_di ( 
`ID` bigint  COMMENT "主键id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`CONFIGURE_TYPE` int  COMMENT "配置类型" ,
`MARKET` int  COMMENT "市场" ,
`ACCOUNT_CATEGORY` int  COMMENT "账户类型" ,
`ENTRUST_WAY` bigint  COMMENT "委托方式" ,
`OPTION_PRODUCT_TYPE` int  COMMENT "期权产品类型" ,
`CONTENT` string  COMMENT "内容" ,
`STATUS` int  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` bigint  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_formula_configure_di' 
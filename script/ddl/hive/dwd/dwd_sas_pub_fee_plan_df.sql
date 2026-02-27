create external table  sahm_dwd.dwd_sas_pub_fee_plan_df ( 
`ID` bigint  COMMENT "自增ID" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`PLAN_NAME` string  COMMENT "组合名称" ,
`PLAN_CODE` string  COMMENT "组合编码" ,
`FEE_PLAN_TYPE` int  COMMENT "组合类型：0未设置；1佣金；2代扣代缴；3服务费" ,
`PLAN_LEVEL` int  COMMENT "组合级别" ,
`MARKET` int  COMMENT "市场" ,
`DEFAULT_FLAG` int  COMMENT "是否为默认组合：1 默认；2非默认" ,
`BEGIN_TIME` string  COMMENT "开始时间" ,
`END_TIME` string  COMMENT "结束时间" ,
`DELETE_FLAG` int  COMMENT "是否删除：0正常；1已删除" ,
`FLAG_BIT` bigint  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`STOCK_TYPE` bigint  COMMENT "证券类型" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pub_fee_plan_df' 
create external table  sahm_dwd.dwd_sas_agt_risk_info_df ( 
`id` bigint COMMENT "PK" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`occur_date` string COMMENT "发生日期" ,
`member_id` bigint COMMENT "用户id" ,
`bss_account` string COMMENT "证券账号" ,
`fund_account` string COMMENT "资金账号" ,
`market` string COMMENT "市场[P,K]" ,
`currency` string COMMENT "币种" ,
`risk_level` int COMMENT "风险级别[1:风险警示；2：追保；3：预平仓；4:平仓]" ,
`risk_ratio` decimal(32,9) COMMENT "风险比率[港A：MV\PV, 美股：风险比率](填触发监控的值)" ,
`risk_detail` string COMMENT "风险详情[json]" ,
`remark` string COMMENT "备注" ,
`status` int COMMENT "状态[0：作废；1：正常]" ,
`features` string COMMENT "次要字段" ,
`features_version` int COMMENT "次要字段版本" ,
`flag_bit` bigint COMMENT "flag_bit" ,
`flag_version` int COMMENT "flag_bit版本" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '风控信息'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_risk_info_df' 
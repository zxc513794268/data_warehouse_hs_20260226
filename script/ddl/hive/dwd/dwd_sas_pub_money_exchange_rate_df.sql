create external table  sahm_dwd.dwd_sas_pub_money_exchange_rate_df ( 
`id` int COMMENT "" ,
`type` int COMMENT "汇率类型[1:换汇汇率 2:ANB汇率;3:即期汇率;4:账面汇率;5:交易所汇率]" ,
`currency` string COMMENT "源币种[SAR:沙币, USD:美元]" ,
`target_currency` string COMMENT "目标币种[SAR:沙币, USD:美元]" ,
`rate` decimal(32,9) COMMENT "汇率[1:换汇汇率]" ,
`calculate_method` int COMMENT "计算方式[0乘汇率，1除汇率]" ,
`markup` decimal(32,9) COMMENT "markup利润值" ,
`remark` string COMMENT "备注" ,
`begin_time` string COMMENT "开始时间" ,
`end_time` string COMMENT "结束时间" ,
`display_no` int COMMENT "排序字段" ,
`features` string COMMENT "features" ,
`flag_bit` bigint COMMENT "flagBit[第一位:未同步汇率]" ,
`flag_version` int COMMENT "flagVersion" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '汇率表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pub_money_exchange_rate_df' 
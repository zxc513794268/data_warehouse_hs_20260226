create external table  sahm_dwd.dwd_sas_agt_margin_contract_fee_log_di ( 
`id` bigint COMMENT "主键ID" ,
`margin_contract_id` bigint COMMENT "合约id" ,
`used_days` int COMMENT "使用天数" ,
`charging_days` int COMMENT "计费天数" ,
`fee_amount` decimal(32,9) COMMENT "费用" ,
`vat_fee_amount` decimal(32,9) COMMENT "vat费用" ,
`charge_time` string COMMENT "扣款时间" ,
`charge_status` int COMMENT "扣款状态" ,
`pay_type` int COMMENT "付款方式" ,
`create_time_utc` string COMMENT "创建时间" ,
`update_time_utc` string COMMENT "修改时间" ,
`deduct_fee_date` int COMMENT "扣费时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '融资合约扣费记录表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_margin_contract_fee_log_di' 
create external table  sahm_ods.ods_ksa_ows_statement_base_info_di ( 
`id` bigint COMMENT "主键" ,
`statement_date` string COMMENT "结单日期" ,
`date_type` int COMMENT "结单类型[1:日,2:月]" ,
`funds_account` string COMMENT "基金账号" ,
`account_number` string COMMENT "华盛号" ,
`statement_send` int COMMENT "是否发送结单,[0:否,1:是]" ,
`status` int COMMENT "状态[0:无效 1:有效]" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "修改时间" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "修改人" ,
`base_money_account_id` bigint COMMENT "资金账户ID" )
comment '统一结单：基础信息'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_ows_statement_base_info_di' 
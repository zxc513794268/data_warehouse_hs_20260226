create external table  sahm_ods.ods_ksa_crm_accredited_investor_di ( 
`id` int COMMENT "" ,
`member_id` bigint COMMENT "客户id" ,
`start_time` string COMMENT "开始时间" ,
`end_time` string COMMENT "结束时间" ,
`status` int COMMENT "状态：0-作废，1-正常，2-到期" ,
`features` string COMMENT "json特征：{}" ,
`features_version` int COMMENT "features版本" ,
`updated_by` string COMMENT "更新人：SYSTEM/ADMIN" ,
`updated_time` string COMMENT "更新时间" ,
`created_by` string COMMENT "创建人：SYSTEM/ADMIN" ,
`created_time` string COMMENT "创建时间" ,
`investor_type` int COMMENT "投资者类型[0:未设置，1：个人，2:机构]" ,
`remark` string COMMENT "备注信息" ,
`introducer` string COMMENT "介绍人" )
comment '合格投资者表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_crm_accredited_investor_di' 
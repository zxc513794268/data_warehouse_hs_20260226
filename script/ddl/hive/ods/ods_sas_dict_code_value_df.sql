create external table  sahm_ods.ods_sas_dict_code_value_df ( 
`id` bigint COMMENT "pk" ,
`region` string COMMENT "地区 code [DEFAULT, CHN, HKG, USA, NZL, SGP, SAU]  " ,
`app` string COMMENT "应用 code 如 DICT" ,
`group` string COMMENT "分组 code" ,
`collection` string COMMENT "集合 code" ,
`code` string COMMENT "具体 code_value item 的 code" ,
`value` string COMMENT "具体 code_value item 的 value / name" ,
`ext` string COMMENT "具体 code_value item 的 扩展信息" ,
`remark` string COMMENT "备注信息" ,
`display_no` int COMMENT "显示顺序值 升序" ,
`deleted` int COMMENT "软删除/作废 [0:否,1:是]" ,
`created_by` string COMMENT "创建人" ,
`created_time` string COMMENT "创建时间" ,
`updated_by` string COMMENT "更新人" ,
`updated_time` string COMMENT "更新时间" )
comment '数据字典'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_sas_dict_code_value_df' 
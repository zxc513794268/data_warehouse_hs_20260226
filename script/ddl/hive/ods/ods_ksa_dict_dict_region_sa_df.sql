create external table  sahm_ods.ods_ksa_dict_dict_region_sa_df ( 
`id` int COMMENT "pk" ,
`parent_id` int COMMENT "父级ID" ,
`level_type` int COMMENT "行政级别" ,
`code` string COMMENT "地区代码" ,
`name` string COMMENT "行政区划名称" ,
`name_i18n` string COMMENT "行政区划繁体名称" ,
`zip_code` string COMMENT "邮政编码" ,
`deleted` int COMMENT "[0：未删除, 1：已删除]" ,
`remark` string COMMENT "备注" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" )
comment '沙特行政区划表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_dict_dict_region_sa_df' 
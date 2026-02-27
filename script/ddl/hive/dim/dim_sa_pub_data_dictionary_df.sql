CREATE EXTERNAL TABLE sahm_dim.dim_sa_pub_data_dictionary_df
(
    module_source        STRING COMMENT '来源：BSS\;CRM\;APP',
    enume_field          STRING COMMENT '枚举',
    table_field          STRING COMMENT '表字段',
    enume_field_comm     STRING COMMENT '枚举含义',
    source_db            STRING COMMENT '来源',
    source_table         STRING COMMENT '来源表',
    enume_field_value    STRING COMMENT '枚举子项',
    enume_field_value_en STRING COMMENT '枚举子项英文标识',
    enume_field_value_cn STRING COMMENT '枚举子项中文释义',
    created_time         STRING COMMENT '创建时间',
    updated_time         STRING COMMENT '更新时间'
)
    COMMENT '数据字典表'
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3://sa-hs-onedata-uat/batch/sahm_dim/dim_sa_pub_data_dictionary_df'
    TBLPROPERTIES (
        'bucketing_version' = '2',
        'transient_lastDdlTime' = '1692108664')

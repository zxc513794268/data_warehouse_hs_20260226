CREATE EXTERNAL TABLE sahm_dim.dim_sa_pub_translation_value_df (
source STRING  COMMENT '使用源',
module_group  STRING  COMMENT '使用模块',
english_text STRING  COMMENT '英语文本',
arabic_text STRING  COMMENT '阿语文本',
chinese_text STRING COMMENT '中文文本',
create_time TIMESTAMP COMMENT '创建时间',
update_time TIMESTAMP COMMENT '更新时间'
)
COMMENT '文本翻译维表--人工维护'
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
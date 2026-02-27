CREATE EXTERNAL TABLE sahm_dim.dim_sa_calendar_manually_df (
trade_date STRING  COMMENT '日期:yyyy-MM-dd',
us_clear_status  STRING  COMMENT '美股是否清算',
created_by STRING  COMMENT '创建人',
create_time TIMESTAMP COMMENT '创建时间',
update_time TIMESTAMP COMMENT '更新时间'
)
COMMENT '人工维护清算日历表'
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
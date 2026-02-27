CREATE EXTERNAL TABLE IF NOT EXISTS ads_sa_data_sensors_active_summary_di(
     `init_date`           STRING         COMMENT  '数据日期'
    ,`device_cnt`          INT            COMMENT  '活跃设备数'
    ,`device_add`          INT            COMMENT  '当天新增设备数'
    ,`visit_device_cnt`    INT            COMMENT  '游客设备数量'
    ,`visit_device_ratio`  DECIMAL(32,5)  COMMENT  '游客设备数占比:游客设备数/活跃设备数'
    ,`user_cnt`            INT            COMMENT  '活跃用户数'
    ,`user_add`            INT            COMMENT  '当天新增活跃用户数'
    ,`active_user_ratio`   DECIMAL(32,5)  COMMENT  '新增活跃用户占比:新增活跃用户数/活跃用户数'
    ,`created_by`          STRING         COMMENT  '创建人'
    ,`updated_by`          STRING         COMMENT  '更新人'
    ,`created_time`        TIMESTAMP      COMMENT  '创建时间'
    ,`updated_time`        TIMESTAMP      COMMENT  '更新时间'
)
COMMENT 'sahm Data展业报表--神策活跃用户统计'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
's3://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_data_sensors_active_summary_di'
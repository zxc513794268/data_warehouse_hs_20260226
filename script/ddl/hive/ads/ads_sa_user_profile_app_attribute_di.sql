CREATE EXTERNAL TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_user_profile_app_attribute_di`(
     member_id        STRING         COMMENT  '用户ID'
    ,hs_no	       STRING         COMMENT  '华盛号(sahm ID)'
    ,account_owner_id STRING         COMMENT  '客户号(bss_id)'
    ,number_of_app_launches_in_last_7_days int COMMENT  '最近7天启动次数'
    ,number_of_app_launches_in_last_30_days int COMMENT  '最近30天启动次数'
    ,last_app_login_time STRING         COMMENT  '最近一次登录时间'
    ,average_daily_app_usage_time_in_last_30_days decimal(32,2)  COMMENT  '最近30天日均使用时长(分钟级)'
    ,average_daily_app_usage_time_in_last_7_days decimal(32,2)         COMMENT  '最近7天日均使用时长(分钟级)'
    ,last_app_usage_time  decimal(32,2)         COMMENT  '最近一次使用时长(分钟级)'
    ,number_of_app_launches_in_last_7th_day int COMMENT  '前第7天启动次数'
    ,number_of_app_launches_in_last_30th_day int COMMENT  '前第30天启动次数'
    ,app_usage_time_in_last_7th_day decimal(32,2)         COMMENT  '前第7天使用时长(分钟级)'
    ,app_usage_time_in_last_30th_day decimal(32,2)         COMMENT  '前第30天使用时长(分钟级)'
    ,last_view_acct_page_time string         COMMENT  '最近一次浏览开户页面时间'
    ,created_by           STRING         COMMENT  '创建人'
    ,updated_by           STRING         COMMENT  '更新人'
    ,created_time         TIMESTAMP      COMMENT  '创建时间'
    ,updated_time         TIMESTAMP      COMMENT  '更新时间'
)
COMMENT '用户画像标签-用户行为(app行为)'
PARTITIONED BY (`ds` string)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
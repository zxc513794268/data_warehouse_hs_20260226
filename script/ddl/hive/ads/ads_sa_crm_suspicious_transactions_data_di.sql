CREATE EXTERNAL TABLE `sahm_ads.ads_sa_crm_suspicious_transactions_data_di`(
`init_date` string COMMENT '数据日期',
`curr_date` string COMMENT '实际日期',
`curr_time` string COMMENT '发生时间',
`entrust_no` string COMMENT '委托编号',
`client_id` string COMMENT '客户编号',
`client_name` string COMMENT '客户名称',
`entrust_bs` int COMMENT '买卖方向',
`stock_code` string COMMENT '证券代码',
`entrust_price` decimal(32,9) COMMENT '委托价格',
`entrust_amount` decimal(32,9) COMMENT '委托数量',
`business_amount` decimal(32,9) COMMENT '成交数量',
`gear_cnt` decimal(32,9) COMMENT '档位价格（订单数量）',
`exception_type` string COMMENT '异常类型',
`client_id_2` string COMMENT '客户编号',
`client_name_2` string COMMENT '客户名称',
`entrust_price_2` decimal(32,9) COMMENT '委托价格',
`exchange_type` string COMMENT '市场(SA)',
`features` string COMMENT '扩展字段',
`created_time` timestamp COMMENT '创建时间',
`updated_time` timestamp COMMENT '更新时间',
`pre_close` decimal(32,9) COMMENT '上日股票收市价',
`entrustvspre` string COMMENT '客户委托价与上日收市价比较(格式XXX.XXX:XXX.XXX)',
`volume` decimal(32,9) COMMENT '当日股票于市场总成交（格式XXX.XX股)',
`volume_ratio` string COMMENT '客户当日成交总量占当日市场该股票总成交百分比,格式XX.XXX%',
`close` decimal(32,9) COMMENT '股票当日收市价',
`ave_close` decimal(32,9) COMMENT '该股票当日的平均成交价格(格式XX.XXX)',
`reg_channel` string COMMENT '客户注册时的渠道号',
`biz_type` string COMMENT '是否为白名单用户')
COMMENT '可疑交易信息表'
PARTITIONED BY (
`ds` string)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_crm_suspicious_transactions_data_di'

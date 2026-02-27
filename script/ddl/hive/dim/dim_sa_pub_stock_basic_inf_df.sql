CREATE EXTERNAL TABLE `sahm_dim.dim_sa_pub_stock_basic_inf_df`(
  `stock_code` string COMMENT 'bss股票代码',
  `security_code` string COMMENT '行情股票代码',
  `stock_type` string COMMENT 'bss股票类型',
  `security_type` string COMMENT '行情股票类型',
  `exchange_type` string COMMENT '市场',
  `stock_name` string COMMENT '股票名称',
  `stock_name_tc` string COMMENT '股票名称繁体',
  `stock_name_en` string COMMENT '股票名称英文',
  `stock_name_sa` string COMMENT '股票名称沙文',
  `total_market_value` decimal(32,9) COMMENT '总市值',
  `listing_date` string COMMENT '上市日期/过期日期',
  `delisting_date` string COMMENT '退市日期',
  `suspend_date` string COMMENT '停牌日期',
  `suspend_days` int COMMENT '停牌天数',
  `expire_date` string COMMENT '过期日期',
  `due_days` int COMMENT '过期天数',
  `lot_size` int COMMENT '每手最低股数',
  `is_china_biotics` string COMMENT '是否为中概股-美股',
  `linked_stock` string COMMENT '关联股票',
  `contract_size` string COMMENT '合约数量',
  `delivery_quantity` string COMMENT '交割数量',
  `status` string COMMENT '状态',
  `stock_plate` string COMMENT '股票板块',
  `stock_plate_name` string COMMENT '股票板块名称',
  `created_time` string COMMENT '创建时间',
  `updated_time` string COMMENT '更新时间')
COMMENT '股票基本信息表'
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://sa-hs-onedata-uat/batch/sahm_dim/dim_sa_pub_stock_basic_inf_df'
TBLPROPERTIES (
  'bucketing_version'='2',
  'last_modified_by'='hadoop',
  'last_modified_time'='1686626044',
  'transient_lastDdlTime'='1686626044')


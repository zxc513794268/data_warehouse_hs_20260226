CREATE TABLE `sahm_ads.ads_app_search_stock_weight_df` (
  `security_code` varchar(255) NOT NULL COMMENT "股票代码",
  `data_type` bigint(20) NOT NULL COMMENT "股票类型",
  `search_weight` double NOT NULL COMMENT "搜索权重",
  INDEX idx_security_code (`security_code`) USING BITMAP COMMENT '股票代码'
) ENGINE=OLAP
PRIMARY KEY(`security_code`)
COMMENT "热门股票及自选股"
DISTRIBUTED BY HASH(`security_code`) BUCKETS 32
PROPERTIES (
"replication_num" = "2",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);

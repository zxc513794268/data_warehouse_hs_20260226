CREATE TABLE IF NOT EXISTS ads_sa_data_stock_attention_rank_di(
  init_date                 date            NULL    COMMENT '报表日期',
  stock_market              varchar(200)    NULL    COMMENT '股票归属市场',
  stock_code                varchar(200)    NULL    COMMENT '股票代码',
  week_date                 date            NULL    COMMENT '每周六日期',
  stock_name                varchar(200)    NULL    COMMENT '股票名称',
  attention_num             bigint          NULL    COMMENT '股票关注数',
  main_rank                 bigint          NULL    COMMENT '排名',
  day_add_attention_num     bigint          NULL    COMMENT '7日排名浮动',
  day_add_rank              bigint          NULL    COMMENT '每日新增关注人数排名',
  week_add_attention_num    bigint          NULL    COMMENT '每周新增关注人数',
  week_add_rank             bigint          NULL    COMMENT '每周新增关注人数排名',
  created_date              datetime        NULL    COMMENT '创建日期'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`, `stock_market`, `stock_code`)
COMMENT "自选股关注度"
PARTITION BY RANGE(`init_date`)
(PARTITION p2023 VALUES [("2023-01-01"), ("2024-01-01")))
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "false",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Shanghai",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.buckets" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
CREATE TABLE IF NOT EXISTS sahm_feature_ads.ads_sa_data_open_account_deposit_detail_df
(
    init_date                             DATE          NULL    COMMENT '报表日期'
    ,member_id                            VARCHAR(200)  NULL    COMMENT '用户ID'
    ,event_type                           int           NULL    COMMENT '事件类型: 1.进入开户首页 2.提交开户申请 3.发起入金 4.进入开户流程'
    ,occur_date                           DATE          NULL    COMMENT '事件发生日期'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`,`member_id`,`event_type`)
COMMENT "开户入金事件发生时间表"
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
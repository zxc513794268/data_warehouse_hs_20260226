CREATE TABLE ads_sa_app_einvoice_client_tax_data_redo_finish_di
(
    invoice_date date     NOT NULL COMMENT '开票日期',
    account_cnt  int      NOT NULL COMMENT '用户数',
    update_time  datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '数据更新时间'
) ENGINE = OLAP PRIMARY KEY(invoice_date)
COMMENT "沙特金融发票数据任务完成记录"
PARTITION BY RANGE(invoice_date)
(PARTITION p20230101 VALUES [("2023-01-01"), ("2024-01-01")))
DISTRIBUTED BY HASH(invoice_date) BUCKETS 1
PROPERTIES (
"replication_num" = "2",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Shanghai",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.buckets" = "2",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);

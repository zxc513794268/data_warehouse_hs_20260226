CREATE TABLE sahm_ads.ads_sa_data_client_huoke_loss_di (
    init_date date not null COMMENT '日期',
    day_loss_cnt int COMMENT '每日流失人数',
    day_loss_amount decimal(32,9) COMMENT '每日流失出资金额USD',
    month_loss_cnt int COMMENT '每月流失人数',
    month_loss_amount decimal(32,9) COMMENT '每月流失出资金额USD',
    add_day_loss_cnt int COMMENT '每日新增流失人数',
    add_day_loss_amount decimal(32,9) COMMENT '每日新增流失出资金额USD',
    add_month_loss_cnt int COMMENT '每月新增流失人数',
    add_month_loss_amount decimal(32,9) COMMENT '每月新增流失出资金额USD',
    created_time datetime COMMENT '创建时间',
    updated_time datetime COMMENT '更新时间'
) ENGINE=OLAP
PRIMARY KEY(init_date)
COMMENT "流失数据"
DISTRIBUTED BY HASH(init_date) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
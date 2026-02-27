CREATE TABLE sahm_ads.ads_sa_crm_client_asset_jour_di(
    member_id varchar(64) NULL COMMENT '用户ID',
    trade_date date NULL COMMENT '交易日期',
    business_type int(11) NULL COMMENT '业务类型：1、2、3...12等',
    actual_balance_usd decimal(32, 9) NULL COMMENT '实际发生金额USD',
    actual_balance_sar decimal(32, 9) NULL COMMENT '实际发生金额SAR',
    created_time datetime NULL COMMENT '创建时间',
    updated_time datetime NULL COMMENT '更新时间'
) ENGINE = OLAP
DUPLICATE KEY(member_id, trade_date, business_type)
COMMENT '用户出入资汇总表'
DISTRIBUTED BY HASH(member_id) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);






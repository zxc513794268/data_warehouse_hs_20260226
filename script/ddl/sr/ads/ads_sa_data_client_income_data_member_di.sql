CREATE TABLE sahm_ads.ads_sa_data_client_income_data_member_di
(
    init_date                  DATE COMMENT "数据日期",
    trade_date                 DATE COMMENT "交易日期",
    member_id                  VARCHAR(50) COMMENT "用户ID",
    exchange_type              VARCHAR(10) COMMENT "市场",
    money_type                 VARCHAR(10) COMMENT "币种",
    trade_fare0_stock          DECIMAL(32, 9) COMMENT "交易佣金-正股",
    trade_farex_stock          DECIMAL(32, 9) COMMENT "交易其他代收费用-正股",
    trade_fare0_der            DECIMAL(32, 9) COMMENT "交易佣金-非正股",
    trade_farex_der            DECIMAL(32, 9) COMMENT "交易其他代收费用-非正股",
    trade_fare0_other          DECIMAL(32, 9) COMMENT "交易佣金-其他",
    trade_farex_other          DECIMAL(32, 9) COMMENT "交易其他代收费用-其他",
    stock_transfer_net_fee     DECIMAL(32, 9) COMMENT "转股净收入",
    stock_transfer_other_fee   DECIMAL(32, 9) COMMENT "转股代收费用",
    penalty                    DECIMAL(32, 9) COMMENT "美股融资收入:沙股融资Free Margin收入",
    short_penalty              DECIMAL(32, 9) COMMENT "美股融券收入:沙股融资Murabaha收入",
    total_income               DECIMAL(32, 9) COMMENT "总收入",
    total_income_act_sa        DECIMAL(32, 9) COMMENT '沙股实际总收入',
    total_income_act_us_stock  DECIMAL(32, 9) COMMENT '美股正股股实际总收入',
    total_income_act_us_option DECIMAL(32, 9) COMMENT '美股期权股实际总收入',
    created_by                 VARCHAR(50) COMMENT "创建人",
    updated_by                 VARCHAR(50) COMMENT "更新人",
    created_time               DATETIME COMMENT "创建时间",
    updated_time               DATETIME COMMENT "更新时间"
) ENGINE = OLAP DUPLICATE KEY(init_date, trade_date,member_id, exchange_type, money_type)
COMMENT "用户日收入表"
      PARTITION BY RANGE(init_date)
(
	START ("2023-01-01") END ("2025-05-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(init_date) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Riyadh",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.history_partition_num" = "0",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
CREATE TABLE sahm_ads.ads_bss_report_hq_half_hour_volume_us_di
(
    kline_date    DATE COMMENT '交易日期,yyyy-MM-dd',
    kline_time    INT COMMENT '交易时分(7位数，最多精确到毫秒),hhmmssSSS',
    stock_code    VARCHAR(120) COMMENT '股票代码',
    market        STRING COMMENT '市场',
    volume        DECIMAL(32, 9) COMMENT '成交量',
    volume_pre    DECIMAL(32, 9) COMMENT '盘前成交量',
    volume_mid    DECIMAL(32, 9) COMMENT '盘前成交量',
    volume_post   DECIMAL(32, 9) COMMENT '盘后成交量',
    turnover      DECIMAL(32, 9) COMMENT '成交量',
    turnover_pre  DECIMAL(32, 9) COMMENT '盘前成交额',
    turnover_mid  DECIMAL(32, 9) COMMENT '盘前成交额',
    turnover_post DECIMAL(32, 9) COMMENT '盘后成交额'
) ENGINE=OLAP
PRIMARY KEY(kline_date, kline_time, stock_code)
COMMENT "美股行情半小时成交量"
 PARTITION BY RANGE(kline_date)
(
	START ("2023-01-01") END ("2025-05-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(stock_code) BUCKETS 3
PROPERTIES (
"replication_num" = "2",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.time_zone" = "Asia/Riyadh",
"dynamic_partition.start" = "-2147483648",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p",
"dynamic_partition.buckets" = "2",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
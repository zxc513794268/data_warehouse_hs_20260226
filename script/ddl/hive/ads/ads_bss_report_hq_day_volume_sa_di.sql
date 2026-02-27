CREATE EXTERNAL TABLE sahm_ads.ads_bss_report_hq_day_volume_sa_di
(
    kline_date    STRING COMMENT '交易日期,yyyy-MM-dd',
    stock_code    STRING COMMENT '股票代码',
    market        STRING COMMENT '市场',
    volume        DECIMAL(32, 9) COMMENT '成交量',
    volume_pre    DECIMAL(32, 9) COMMENT '盘前成交量',
    volume_mid    DECIMAL(32, 9) COMMENT '盘前成交量',
    volume_post   DECIMAL(32, 9) COMMENT '盘后成交量',
    turnover      DECIMAL(32, 9) COMMENT '成交量',
    turnover_pre  DECIMAL(32, 9) COMMENT '盘前成交额',
    turnover_mid  DECIMAL(32, 9) COMMENT '盘前成交额',
    turnover_post DECIMAL(32, 9) COMMENT '盘后成交额'
) COMMENT '沙股行情日成交量'
    PARTITIONED BY (ds STRING COMMENT '分区字段,kline_date 业务主键：kline_date+stock_code')
    STORED AS PARQUET;

CREATE TABLE sahm_ads.ads_sa_data_sms_send_quality_di
(
    send_date                 date COMMENT '发送日期',
    country_code              varchar(50) COMMENT '国家代码',
    gateway                   int COMMENT '短信网关标识  [10:BAB; 20:Deewan;30: Infinito； 40:Plivo; 70:阅信; 90:梦网]',
    gateway_name              varchar(100) COMMENT '网关名称(供应商)',
    notice_send_cnt           bigint COMMENT '通知发送总数',
    notice_send_success_cnt   bigint COMMENT '通知发送成功数',
    notice_submit_success_cnt bigint COMMENT '通知提交成功数',
    notice_send_success_rate  decimal(32, 9) COMMENT '通知发送成功率',
    market_send_cnt           bigint COMMENT '营销发送总数',
    market_send_success_cnt   bigint COMMENT '营销发送成功数',
    market_submit_success_cnt bigint COMMENT '营销提交成功数',
    market_send_success_rate  decimal(32, 9) COMMENT '营销发送成功率',
    ds                        char(10) COMMENT '分区日期（发送日期）'
) ENGINE=OLAP
DUPLICATE KEY(send_date,country_code,gateway)
 COMMENT '短信发送质量统计，业务主键：send_date+country_code+gateway'
    PARTITION BY RANGE(send_date)
(
	START ("2024-01-01") END ("2024-12-31") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(country_code) BUCKETS 3
PROPERTIES (
	"replication_num" = "3",
	"dynamic_partition.enable" = "true",
	"dynamic_partition.time_unit" = "DAY",
	"dynamic_partition.time_zone" = "Asia/Riyadh",
	"dynamic_partition.start" = "-180",
	"dynamic_partition.end" = "5",
	"dynamic_partition.prefix" = "p",
	"dynamic_partition.buckets" = "3",
	"in_memory" = "false",
	"storage_format" = "DEFAULT",
	"enable_persistent_index" = "false",
	"compression" = "LZ4"
);


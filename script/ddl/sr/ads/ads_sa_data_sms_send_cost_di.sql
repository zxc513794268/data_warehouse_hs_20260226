CREATE TABLE sahm_ads.ads_sa_data_sms_send_cost_di
(
    send_date    date COMMENT '发送日期',
    biz_type_en  varchar(100) COMMENT '业务类型英文名',
    msg_scene    varchar(100) COMMENT '消息场景',
    send_cnt     bigint COMMENT '发送条数',
    paid_cnt     bigint COMMENT '计费条数',
    paid_cnt_avg decimal(32, 9) COMMENT '平均计费数',
    cost         decimal(32, 9) COMMENT '短信成本',
    ds           char(10) COMMENT '分区日期（发送日期）'
) ENGINE=OLAP
DUPLICATE KEY(send_date,biz_type_en,msg_scene)
  COMMENT '短信发送成本统计，业务主键：send_date+biz_type_en+msg_sence'
    PARTITION BY RANGE(send_date)
(
	START ("2024-01-01") END ("2024-12-31") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(biz_type_en) BUCKETS 3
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


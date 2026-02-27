CREATE TABLE sahm_ads.ads_sa_data_auth_code_send_usage_di
(
    auth_way          int COMMENT '验证方式:[0:手机验证码 1:邮箱验证码]',
    send_date         date COMMENT '发送日期',
    auth_type_cn      varchar(30) COMMENT '认证类型（注册验证码、开户验证码）',
    send_cnt          bigint COMMENT '发送量',
    send_success_cnt  bigint COMMENT '送达量',
    send_success_rate decimal(32, 9) COMMENT '送达率',
    open_cnt          bigint COMMENT '打开量（邮件才有）',
    open_rate         decimal(32, 9) COMMENT '打开率（邮件才有）',
    used_cnt          bigint COMMENT '使用量',
    used_rate         decimal(32, 9) COMMENT '使用率',
    ds                char(10) COMMENT '分区日期（发送日期）'
) ENGINE=OLAP
DUPLICATE KEY(auth_way,send_date,auth_type_cn)
COMMENT '短信、邮件验证码发送及使用统计，业务主键：auth_way+send_date+auth_type_cn'
    PARTITION BY RANGE(send_date)
(
	START ("2024-01-01") END ("2024-12-31") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(auth_way) BUCKETS 2
PROPERTIES (
	"replication_num" = "3",
	"dynamic_partition.enable" = "true",
	"dynamic_partition.time_unit" = "DAY",
	"dynamic_partition.time_zone" = "Asia/Riyadh",
	"dynamic_partition.start" = "-180",
	"dynamic_partition.end" = "5",
	"dynamic_partition.prefix" = "p",
	"dynamic_partition.buckets" = "2",
	"in_memory" = "false",
	"storage_format" = "DEFAULT",
	"enable_persistent_index" = "false",
	"compression" = "LZ4"
);

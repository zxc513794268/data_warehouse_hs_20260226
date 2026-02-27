CREATE TABLE sahm_ads.ads_sa_data_mail_send_domain_di
(
    send_date         date COMMENT '发送日期',
    email_domain_type varchar(100) COMMENT '邮箱域名类型：【Gmail,Outlook,Hotmail,Yahoo,Icloud,其他】',
    send_cnt          bigint COMMENT '发送量',
    send_success_cnt  bigint COMMENT '发送成功量',
    send_success_rate decimal(32, 9) COMMENT '发送成功率',
    open_cnt          bigint COMMENT '打开量',
    open_rate         decimal(32, 9) COMMENT '打开率',
    click_cnt         bigint COMMENT '点击量',
    click_rate        decimal(32, 9) COMMENT '点击率',
    ds                char(10) COMMENT '分区日期（发送日期）'
) ENGINE=OLAP
DUPLICATE KEY(send_date,email_domain_type)
 COMMENT '邮件发送按域名统计，业务主键：send_date+email_domain_type'
    PARTITION BY RANGE(send_date)
(
	START ("2024-01-01") END ("2024-12-31") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(email_domain_type) BUCKETS 3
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

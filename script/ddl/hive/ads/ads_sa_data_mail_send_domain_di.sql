CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_mail_send_domain_di
(
    send_date         string COMMENT '发送日期',
    email_domain_type string COMMENT '邮箱域名类型：【Gmail,Outlook,Hotmail,Yahoo,Icloud,其他】',
    send_cnt          bigint COMMENT '发送量',
    send_success_cnt  bigint COMMENT '发送成功量',
    send_success_rate decimal(32, 9) COMMENT '发送成功率',
    open_cnt          bigint COMMENT '打开量',
    open_rate         decimal(32, 9) COMMENT '打开率',
    click_cnt         bigint COMMENT '点击量',
    click_rate        decimal(32, 9) COMMENT '点击率'
) COMMENT '邮件发送按域名统计，业务主键：send_date+email_domain_type'
    PARTITIONED BY (ds string COMMENT '分区日期（发送日期）')
    STORED AS PARQUET;
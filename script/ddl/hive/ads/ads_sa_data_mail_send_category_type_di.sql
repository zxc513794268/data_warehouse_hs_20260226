CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_mail_send_category_type_di
(
    send_date         string COMMENT '发送日期',
    category_type     int COMMENT '类别：[-1：验证码、1:营销、2:通知、3:资讯、4:结单、5:客服]',
    category_type_cn  string COMMENT '类别中文名:[验证码,营销类,通知类,资讯类,结单类,客服类]',
    send_cnt          bigint COMMENT '发送量',
    send_success_cnt  bigint COMMENT '发送成功量',
    send_success_rate decimal(32, 9) COMMENT '发送成功率',
    open_cnt          bigint COMMENT '打开量',
    open_rate         decimal(32, 9) COMMENT '打开率',
    click_cnt         bigint COMMENT '点击量',
    click_rate        decimal(32, 9) COMMENT '点击率'
) COMMENT '邮件发送按类别统计，业务主键：send_date+category_type'
    PARTITIONED BY (ds string COMMENT '分区日期（发送日期）')
    STORED AS PARQUET;
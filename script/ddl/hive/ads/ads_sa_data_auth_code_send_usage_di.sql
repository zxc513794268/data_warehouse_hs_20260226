CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_auth_code_send_usage_di
(
    auth_way          int COMMENT '验证方式:[0:手机验证码 1:邮箱验证码]',
    send_date         string COMMENT '发送日期',
    auth_type_cn      string COMMENT '认证类型（注册验证码、开户验证码）',
    send_cnt          bigint COMMENT '发送量',
    send_success_cnt  bigint COMMENT '送达量',
    send_success_rate decimal(32, 9) COMMENT '送达率',
    open_cnt          bigint COMMENT '打开量（邮件才有）',
    open_rate         decimal(32, 9) COMMENT '打开率（邮件才有）',
    used_cnt          bigint COMMENT '使用量',
    used_rate         decimal(32, 9) COMMENT '使用率'
) COMMENT '短信、邮件验证码发送及使用统计，业务主键：auth_way+send_date+auth_type_cn'
    PARTITIONED BY (ds string COMMENT '分区日期（发送日期）')
    STORED AS PARQUET;
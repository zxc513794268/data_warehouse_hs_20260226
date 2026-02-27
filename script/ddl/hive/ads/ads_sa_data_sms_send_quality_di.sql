CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_sms_send_quality_di
(
    send_date                 string COMMENT '发送日期',
    country_code              string COMMENT '国家代码',
    gateway                   int COMMENT '短信网关标识  [10:BAB; 20:Deewan;30: Infinito； 40:Plivo; 70:阅信; 90:梦网]',
    gateway_name              string COMMENT '网关名称(供应商)',
    notice_send_cnt           bigint COMMENT '通知发送总数',
    notice_send_success_cnt   bigint COMMENT '通知发送成功数',
    notice_submit_success_cnt bigint COMMENT '通知提交成功数',
    notice_send_success_rate  decimal(32, 9) COMMENT '通知发送成功率',
    market_send_cnt           bigint COMMENT '营销发送总数',
    market_send_success_cnt   bigint COMMENT '营销发送成功数',
    market_submit_success_cnt bigint COMMENT '营销提交成功数',
    market_send_success_rate  decimal(32, 9) COMMENT '营销发送成功率'
) COMMENT '短信发送质量统计，业务主键：send_date+country_code+gateway'
    PARTITIONED BY (ds string COMMENT '分区日期（发送日期）')
    STORED AS PARQUET;
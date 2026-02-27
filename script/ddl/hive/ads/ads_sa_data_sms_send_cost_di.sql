CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_sms_send_cost_di
(
    send_date    string COMMENT '发送日期',
    biz_type_en  string COMMENT '业务类型英文名',
    msg_scene    string COMMENT '消息场景',
    send_cnt     bigint COMMENT '发送条数',
    paid_cnt     bigint COMMENT '计费条数',
    paid_cnt_avg decimal(32, 9) COMMENT '平均计费数',
    cost         decimal(32, 9) COMMENT '短信成本'
) COMMENT '短信发送成本统计，业务主键：send_date+biz_type_en+msg_sence'
    PARTITIONED BY (ds string COMMENT '分区日期（发送日期）')
    STORED AS PARQUET;

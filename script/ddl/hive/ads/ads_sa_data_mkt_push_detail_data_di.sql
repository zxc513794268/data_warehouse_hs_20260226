USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_data_mkt_push_detail_data_di;

CREATE EXTERNAL TABLE ads_sa_data_mkt_push_detail_data_di
(
    `init_date`            STRING COMMENT "推送日期",
    `member_id`            STRING COMMENT "用户id",
    `msg_task_id`          STRING COMMENT '消息计划id',
    `message_template_id`  STRING COMMENT "消息模板id",
    `biz_type`             STRING COMMENT "业务id",
    `task_name`            STRING COMMENT '计划名称',
    `comm_type`            STRING COMMENT '推送类型:1.短信; 2.Andorid Push; 3.iOS Push; 4.站内信; 5.邮件',
    `delivery_date`        STRING COMMENT '触达时间',
    `open_date`            STRING COMMENT '打开日期',
    `app_login_date`       STRING COMMENT '推送后app登录日期',
    `open_us_account_date` STRING COMMENT '推送后美股开户日期',
    `open_sa_account_date` STRING COMMENT '推送后沙股开户日期',
    `first_asset_in_date`  STRING COMMENT '推送后首入资日期称',
    `first_trade_date`     STRING COMMENT '推送后首交易日期',
    `created_by`           STRING COMMENT '创建人',
    `updated_by`           STRING COMMENT '更新人',
    `created_time`         TIMESTAMP COMMENT '创建时间',
    `updated_time`         TIMESTAMP COMMENT '更新时间'
)
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
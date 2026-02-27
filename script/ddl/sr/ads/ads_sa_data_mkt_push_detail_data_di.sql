USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_data_mkt_push_detail_data_di;

CREATE TABLE `ads_sa_data_mkt_push_detail_data_di`
(
    `init_date`            DATE   NOT NULL COMMENT "推送日期",
    `member_id`            BIGINT NOT NULL COMMENT "用户id",
    `msg_task_id`          INT COMMENT '消息计划id',
    `message_template_id`  INT COMMENT "消息模板id",
    `biz_type`             INT COMMENT "业务id",
    `task_name`            VARCHAR(200) COMMENT '计划名称',
    `comm_type`            INT COMMENT '推送类型:1.短信; 2.Andorid Push; 3.iOS Push; 4.站内信; 5.邮件',
    `delivery_date`        VARCHAR(20) COMMENT '触达日期',
    `open_date`            VARCHAR(20) COMMENT '打开日期',
    `app_login_date`       VARCHAR(20) COMMENT '推送后app登录日期',
    `open_us_account_date` VARCHAR(20) COMMENT '推送后美股开户日期',
    `open_sa_account_date` VARCHAR(20) COMMENT '推送后沙股开户日期',
    `first_asset_in_date`  VARCHAR(20) COMMENT '推送后首入资日期',
    `first_trade_date`     VARCHAR(20) COMMENT '推送后首交易日期',
    `created_by`           VARCHAR(100) COMMENT '创建人',
    `updated_by`           VARCHAR(100) COMMENT '更新人',
    `created_time`         DATETIME COMMENT '创建时间',
    `updated_time`         DATETIME COMMENT '更新时间'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`, `member_id`)
COMMENT "营销推送看板数据"
PARTITION BY RANGE(init_date)(
    START ("2025-01-01") END ("2025-08-01") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p",
    "enable_persistent_index" = "true"
);
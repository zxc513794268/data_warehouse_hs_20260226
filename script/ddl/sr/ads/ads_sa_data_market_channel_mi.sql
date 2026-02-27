CREATE TABLE `sahm_ads`.`ads_sa_data_market_channel_mi`
(
    `init_month_date`      DATE COMMENT '数据月份月初:yyyy-MM-01',
    `sell_channel`         BIGINT COMMENT '渠道号',
    `channel_name`         varchar(500) COMMENT '渠道名称',
    `channel_type`         varchar(500) COMMENT '渠道类型',
    `district`             varchar(500) COMMENT '地区',
    `department`           varchar(500) COMMENT '部门',
    `mask_id`              varchar(500) COMMENT 'MASKID',
    `code`                 varchar(500) COMMENT '邀请码',
    `channel_level`        varchar(500) COMMENT '渠道等级',
    `parent_id1`           BIGINT COMMENT '一级父渠道号',
    `parent_id1_name`      varchar(500) COMMENT '一级父渠道名',
    `parent_id2`           BIGINT COMMENT '二级父渠道号',
    `parent_id2_name`      varchar(500) COMMENT '二级父渠道名',
    `parent_id3`           BIGINT COMMENT '三级父渠道号',
    `parent_id3_name`      varchar(500) COMMENT '三级父渠道名',
    `channel_updated_by`   varchar(500) COMMENT '渠道更新人',
    `channel_updated_time` varchar(500) COMMENT '渠道更新时间',
    `channel_created_by`   varchar(500) COMMENT '渠道创建人',
    `channel_created_time` varchar(500) COMMENT '渠道创建时间',
    `created_time`         DATETIME COMMENT '创建时间',
    `updated_time`         DATETIME COMMENT '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(`init_month_date`, `sell_channel`)
COMMENT "每月渠道数据"
PARTITION BY RANGE(init_month_date)(
    START ("2023-01-01") END ("2025-09-01") EVERY (INTERVAL 1 MONTH)
)
DISTRIBUTED BY HASH(`init_month_date`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "MONTH",
"dynamic_partition.end" = "2",
"dynamic_partition.prefix" = "p"
);
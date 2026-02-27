USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_fin_member_hq_visit_report_mi;

CREATE EXTERNAL TABLE ads_sa_fin_member_hq_visit_report_mi
(
    `init_date`              STRING COMMENT '数据日期',
    `member_id`              BIGINT COMMENT '用户id',
    `sahm_id`                BIGINT COMMENT 'user id',
    `month`                  STRING COMMENT '上报月份',
    `start_time`             STRING COMMENT '上报开始时间',
    `end_time`               STRING COMMENT '上报结束时间',
    `first_visit_time`       STRING COMMENT '当月首次使用行情时间',
    `product_name`           STRING COMMENT '上报的行情类型名称',
    `attribution_start_time` STRING COMMENT '业务归因-用户权限开始时间',
    `attribution_end_time`   STRING COMMENT '业务归因-用户权限结束时间',
    `permission_start_time`  STRING COMMENT '用户权限开始时间',
    `permission_end_time`    STRING COMMENT '用户权限结束时间',
    `permission`             STRING COMMENT '终端权限',
    `oper_action`            STRING COMMENT '操作行为',
    `days`                   INT COMMENT '变化天数',
    `oper_source`            STRING COMMENT '操作来源（业务）',
    `source_id`              STRING COMMENT '来源id',
    `source_name`            STRING COMMENT '来源业务名称',
    `remark`                 STRING COMMENT '备注信息',
    `ori_created_date`       STRING COMMENT '源表记录创建时间',
    `ori_created_by`         STRING COMMENT '源表记录创建人',
    `created_time`           TIMESTAMP COMMENT '本条明细创建时间'
)
    PARTITIONED BY (`ds` STRING)
    STORED AS PARQUET;
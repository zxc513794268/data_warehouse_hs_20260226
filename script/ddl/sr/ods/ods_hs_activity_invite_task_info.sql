CREATE TABLE if not exists `sahm_ods`.`ods_hs_activity_invite_task_info`
(
    `id`                  BIGINT COMMENT '业务自增Id',
    `activity_id`         BIGINT COMMENT '活动id',
    `name`                VARCHAR(300) COMMENT '任务名称',
    `biz_type`            INT COMMENT '业务类型[1:邀请注册,2:邀请开户,3:邀请入金,4:邀请交易]',
    `order_no`            INT COMMENT '排序',
    `task_limit_config`   VARCHAR(600) COMMENT '任务限制属性',
    `status`              INT COMMENT '启用状态[0:禁用,1:启用]',
    `remark`              VARCHAR(300) COMMENT '备注',
    `created_by`          VARCHAR(300) COMMENT '创建人',
    `created_time`        DATETIME COMMENT '创建时间',
    `updated_by`          VARCHAR(300) COMMENT '更新人',
    `updated_time`        DATETIME COMMENT '更新时间',
    `task_rule_id`        INT COMMENT '任务规则Id'
)PRIMARY KEY(`id`)
DISTRIBUTED BY HASH(`id`)
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
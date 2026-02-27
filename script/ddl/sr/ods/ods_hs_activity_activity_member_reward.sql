CREATE TABLE if not exists `sahm_ods`.`ods_hs_activity_activity_member_reward`
(
    `id`                BIGINT COMMENT '业务ID',
    `activity_id`       INT COMMENT '活动ID',
    `member_id`         INT COMMENT '用户ID',
    `reward_type`       TINYINT COMMENT '奖励类型 [1:卡券 2:周年庆兑换资格 3:周年庆大奖]',
    `reward_ids`        VARCHAR(1536) COMMENT '奖励id列表',
    `send_type`         TINYINT COMMENT '发放方式[1:自动发放,2:手动发放]',
    `send_status`       TINYINT COMMENT '发放状态[1:待发放,2:发放中,3:已发放,4:发放失败]',
    `sent_time`         DATETIME COMMENT '发放时间',
    `source_type`       TINYINT COMMENT '来源类型 [1: 邀请任务 2: 普通任务]',
    `source_id`         BIGINT COMMENT '来源id',
    `remark`            VARCHAR(1536) COMMENT '备注',
    `features`          json COMMENT '扩展字段',
    `feature_version`   INT COMMENT '扩展字段版本号',
    `deleted`           BIGINT COMMENT '是否删除[否:0 是:记录id]',
    `created_by`        VARCHAR(765) COMMENT '创建者',
    `created_time`      DATETIME COMMENT '创建时间',
    `updated_by`        VARCHAR(765) COMMENT '更新者',
    `updated_time`      DATETIME COMMENT '更新时间'
)PRIMARY KEY(`id`)
DISTRIBUTED BY HASH(`id`)
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
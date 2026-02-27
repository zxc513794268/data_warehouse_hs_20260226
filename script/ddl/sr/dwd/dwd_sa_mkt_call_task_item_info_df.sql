CREATE TABLE sahm_dwd.dwd_sa_mkt_call_task_item_info_df
(
    `member_id`           INT COMMENT "用户id",
    `updated_time`        VARCHAR(32) COMMENT "更新时间",
    `id`                  INT COMMENT "id",
    `task_id`             INT COMMENT "任务ID",
    `sahm_id`             VARCHAR(64) COMMENT "sahm Id",
    `call_status`         INT COMMENT "呼叫状态[0:待呼叫,1:客户忙,未接听,2:待客户回拨,3:已完成外呼任务,4:号码无法接通]",
    `call_detail`         VARCHAR(2048) COMMENT "呼叫结果记录",
    `call_summary`        STRING COMMENT "通话小结",
    `call_owner`          VARCHAR(64) COMMENT "呼叫负责人",
    `last_call_time`      STRING COMMENT "呼叫时间",
    `status`              INT COMMENT "任务状态[0:未分配,1:已分配,2:已剔除]",
    `disabled_reason`     VARCHAR(512) COMMENT "剔除原因",
    `batch_no`            VARCHAR(64) COMMENT "批次号",
    `created_by`          VARCHAR(64) COMMENT "创建人",
    `created_time`        VARCHAR(32) COMMENT "创建时间",
    `updated_by`          VARCHAR(64) COMMENT "更新人",
    `load_time`           VARCHAR(64) COMMENT '加载时间',
    `source_sys_ident`    VARCHAR(64) COMMENT '源系统简称',
    `source_inst`         VARCHAR(64) COMMENT '源系统名称',
    `source_eng_tab_name` VARCHAR(64) COMMENT '源系统表名'
) ENGINE = OLAP DUPLICATE KEY(member_id,updated_time )
COMMENT "呼叫任务条目表"
DISTRIBUTED BY HASH(member_id) BUCKETS 1
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
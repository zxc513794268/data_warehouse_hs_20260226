CREATE TABLE sahm_ads.`ads_gl_common_data_finish_result`
(
    `execution_date` DATE         NOT NULL COMMENT "数据日期",
    `flag_name`      VARCHAR(100) NOT NULL COMMENT "标识名称",
    `flag_type`      INT(11)      NOT NULL COMMENT "标识类型,1.账户分析完成标识",
    `num`            INT(11) NULL COMMENT "数据统计值",
    `status`         INT(11)      NOT NULL COMMENT "状态类型:0-失败 1-成功",
    `create_time`    VARCHAR(100) NULL COMMENT "创建时间",
    `update_time`    VARCHAR(100) NULL COMMENT "更新时间"
) ENGINE=OLAP
DUPLICATE KEY(`execution_date`, `flag_name`)
COMMENT "用户画像数据完成结果表，表名保持跟主站一致"
DISTRIBUTED BY HASH(`execution_date`) BUCKETS 2 
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
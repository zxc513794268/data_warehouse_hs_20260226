CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_task_finish_result_df` (
    `init_date` DATE NOT NULL COMMENT '数据日期',
    `task_name` varchar(100) NOT NULL COMMENT '任务名称',
    `finish_status`   tinyint NOT NULL  COMMENT '任务是否完成：1-是,0-否',
    `created_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `updated_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '更新时间'
)ENGINE=OLAP
PRIMARY KEY(`init_date`, `task_name`)
COMMENT "ads任务完成结果标识查询"
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
PROPERTIES("replication_num" = "3","in_memory" = "false","storage_format" = "DEFAULT");
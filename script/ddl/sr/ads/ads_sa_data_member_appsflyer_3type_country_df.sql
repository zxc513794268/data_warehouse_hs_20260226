CREATE TABLE `sahm_ads`.`ads_sa_data_member_appsflyer_3type_country_df` (
    `member_id`         BIGINT        COMMENT  '用户ID(激活事件为空)'
    ,`reg_country_code` varchar(200) COMMENT '注册国家码'
    ,`open_country_code` varchar(200) COMMENT '开户国家码'
    ,`deposit_country_code` varchar(200) COMMENT '入资国家码'
    ,`created_by`        varchar(20)   COMMENT  '创建人'
    ,`updated_by`        varchar(20)   COMMENT  '更新人'
    ,`created_time`      DATETIME      COMMENT  '创建时间'
    ,`updated_time`      DATETIME      COMMENT  '更新时间'
) ENGINE=OLAP
DUPLICATE KEY(`member_id`)
COMMENT "sahm Data展业报表--AF广告数据注册开户入资人群的注册、开户、入资国家码表"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
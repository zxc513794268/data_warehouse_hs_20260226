CREATE TABLE `dc_t01_et_hq_level2_visit_log`
(
    `member_id`           int(11) NULL COMMENT "用户ID",
    `visited_time`        varchar(65533) NULL COMMENT "访问时间",
    `sid`                 varchar(65533) NULL COMMENT "会话ID",
    `name`                varchar(65533) NULL COMMENT "姓名",
    `address`             varchar(65533) NULL COMMENT "地址",
    `imei`                varchar(65533) NULL COMMENT "设备号",
    `client_type`         int(11) NULL COMMENT "客户端类型 [1:Android 2:" IOS " 7:Windows 8:MAC 10：H5]",
    `market_type`         varchar(65533) NULL COMMENT "市场类型 [US,Saudi]",
    `hq_permission`       varchar(65533) NULL COMMENT "行情权限 [1:basic,2:全美,USDB1:深度买卖档,SA1:沙股1档,SA2:沙股5档,SA3:沙股20档]",
    `exchange`            varchar(65533) NULL COMMENT "交易所 [NAS:纳斯达克证券市场,NYS:纽约证券交易所,ASE:全美证券交易所]",
    `data_type`           varchar(65533) NULL COMMENT "数据类型",
    `security_code`       varchar(65533) NULL COMMENT "股票代码",
    `source`              varchar(65533) NULL COMMENT "访问来源",
    `country`             varchar(65533) NULL COMMENT "国家",
    `ip`                  varchar(65533) NULL COMMENT "IP地址",
    `remark`              varchar(65533) NULL COMMENT "备注",
    `features`            varchar(65533) NULL COMMENT "扩展字段",
    `created_time`        varchar(65533) NULL COMMENT "创建时间",
    `load_time`           varchar(65533) NULL COMMENT "加载时间",
    `source_sys_ident`    varchar(65533) NULL COMMENT "源库简称",
    `source_inst`         varchar(65533) NULL COMMENT "源库",
    `source_eng_tab_name` varchar(65533) NULL COMMENT "源表名"
) ENGINE=OLAP  DUPLICATE KEY(`member_id`, `visited_time`) COMMENT "行情访问日志" DISTRIBUTED BY HASH(`member_id`) BUCKETS 8  PROPERTIES ( "replication_num" = "3", "in_memory" = "false", "storage_format" = "DEFAULT", "enable_persistent_index" = "false", "compression" = "LZ4" );


CREATE TABLE IF NOT EXISTS `ads_sa_crm_cps_user_data_df` (
  `member_id` bigint(20) NOT NULL COMMENT '用户ID',
  `update_date` date COMMENT '归因节点更新日期(注册、开户、入金以及最新归因)',
  `hs_no` bigint(20) COMMENT '华盛号',
  `init_date` date COMMENT '数据日期',
  `client_id` bigint(20) COMMENT '恒生号',
  `name` varchar(300) COMMENT '姓名',
  `phone_number` varchar(300) COMMENT '手机号',
  `owner_status` tinyint COMMENT '客户状态:0-注销(如已开户则是销户)，1-有效',
  `owner_close_date` date COMMENT '客户注销日期(如已开户则是销户日期):yyyy-MM-dd',
  `reg_date` date COMMENT '注册日期',
  `reg_time` datetime COMMENT '注册时间',
  `reg_attribution_channel` varchar(300) COMMENT '注册归因渠道号',
  `open_date` date COMMENT '开户日期',
  `open_time` datetime COMMENT '开户时间',
  `open_attribution_channel` varchar(300) COMMENT '开户归因渠道号',
  `open_status` tinyint COMMENT '开户状态(1-是，0-否)',
  `assets_in_date` date COMMENT '首入资日期',
  `assets_in_time` datetime COMMENT '首入资时间',
  `deposit_attribution_channel` varchar(300) COMMENT '入金归因渠道号',
  `deposit_status` tinyint COMMENT '首入金状态(1-是，0-否)',
  `first_trade_time` datetime COMMENT '首交易时间',
  `first_sa_trade_time` datetime COMMENT '沙股首交易时间',
  `first_us_trade_time` datetime COMMENT '美股首交易时间',
  `attribution_channel` varchar(300) COMMENT '归因渠道号',
  `net_balance_total` decimal(32,9) COMMENT '总净资产',
  `created_time` datetime NOT NULL COMMENT '创建时间',
  `updated_time` datetime NOT NULL COMMENT '更新时间'
)ENGINE=OLAP
PRIMARY KEY(`member_id`)
COMMENT "CPS渠道推广全量用户数据"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 4
PROPERTIES("replication_num" = "3","in_memory" = "false","storage_format" = "DEFAULT");
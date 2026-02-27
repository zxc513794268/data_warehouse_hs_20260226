CREATE TABLE `sahm_ads`.`ads_settlement_portfolio_overview_qi` (
 `statement_date` DATE NOT NULL COMMENT "结单日期",
 `member_id` BIGINT NULL COMMENT "用户ID",
 `init_date` date NOT NULL COMMENT "分区日期",
 `statement_type` int(11) NULL COMMENT "结单类型",
 `hs_no` BIGINT COMMENT '华盛号(sahm_id)',
 `account_owner_id` BIGINT COMMENT '恒生号',
 `client_id` BIGINT COMMENT '恒生客户号',
 `capital_account` varchar(20) COMMENT '资金号(非资金号粒度汇总时为空值)',
 `script_no` INT COMMENT '汇总类型序号',
 `script_type` varchar(200) COMMENT '汇总类型名称',
 `script_type_sa` varchar(200) COMMENT '汇总类型名称-阿语',
 `money_type` varchar(50) COMMENT '币种(无币种要求则为空值)',
 `exchange_rate` decimal(32,9) COMMENT '换汇账面汇率',
 `original_amount` varchar(32) COMMENT '原币种金额',
 `total_dest_equivalent` varchar(32) COMMENT '换汇币种总金额',
 `previous_total_dest_equivalent` varchar(32) COMMENT '上一个季度换汇币种金额',
 `created_by` varchar(50) COMMENT '创建人',
 `updated_by` varchar(50) COMMENT '更新人',
 `created_time` DATETIME COMMENT '创建时间',
 `updated_time` DATETIME COMMENT '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(`statement_date`, `member_id`,`init_date`,  `statement_type`)
COMMENT "统一结单客户资产概况"
PARTITION BY RANGE(init_date)(
    START ("2023-01-01") END ("2025-06-30") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"enable_persistent_index" = "true",
"dynamic_partition.enable" = "true",
"dynamic_partition.time_unit" = "DAY",
"dynamic_partition.end" = "5",
"dynamic_partition.prefix" = "p"
);
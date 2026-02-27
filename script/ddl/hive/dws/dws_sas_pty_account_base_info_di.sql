USE sahm_dws;

DROP TABLE IF EXISTS dws_sas_pty_account_base_info_di;

CREATE EXTERNAL TABLE `dws_sas_pty_account_base_info_di`
(
    `client_id`              STRING COMMENT '客户账号',
    `account_owner_id`       STRING COMMENT '恒生客户账号',
    `fund_account`           STRING COMMENT '恒生资金号',
    `priority_level`         INT COMMENT '主副标记',
    `verify_md5`             STRING COMMENT '签名串',
    `flag_bit`               BIGINT COMMENT '位移标记',
    `features`               STRING COMMENT '扩展json数据结构',
    `create_time_utc`        STRING COMMENT '创建时间',
    `update_time_utc`        STRING COMMENT '修改时间',
    `money_account_type`     BIGINT COMMENT '账户属性',
    `money_account_name`     STRING COMMENT '账号名称',
    `money_account_category` BIGINT COMMENT '账户类别: 1-Cash，2-Margin，3-Comprehensive',
    `account_product`        STRING COMMENT '账户细分类别： 美股(US-CASH/US-MARGIN),沙股(SA-MARGIN-FM/SA-MARGIN-MU/SA-CASH)',
    `account_limit_flag`     BIGINT COMMENT '账户限制',
    `money_account_status`   INT COMMENT '账户状态',
    `account_asset_level`    INT COMMENT '资产级别',
    `open_date`              INT COMMENT '开户资金号日期',
    `close_date`             INT COMMENT '注销资金号日期',
    `remarks`                STRING COMMENT '备注',
    `account_marked_flag`    BIGINT COMMENT '客户标识',
    `new_base_money_id`      BIGINT COMMENT '升降级后新的资金号id',
    `credit_ratio`           DECIMAL(22, 7) COMMENT '信用比率',
    `risk_ratio`             DECIMAL(22, 7) COMMENT '风控比率',
    `org_flag`               STRING COMMENT '客户类别 {1：个人，2：机构，3：自营}',
    `owner_status`           STRING COMMENT '客户状态 {1：正常，2：冻结，3：挂失，4：销户，5：休眠}',
    `owner_open_date`        STRING COMMENT '客户号开户日期',
    `english_name`           STRING COMMENT '英文名',
    `chinese_name`           STRING COMMENT '中文名',
    `pi_flag`                INT COMMENT '是否是专业投资者',
    `purchase_power_flag`    INT COMMENT '统一购买力标识',
    `settle_category`        STRING COMMENT '结息方式',
    `wht_rate`               DECIMAL(22, 7) COMMENT '优惠税率',
    `created_time`           TIMESTAMP COMMENT '创建时间',
    `updated_time`           TIMESTAMP COMMENT '更新时间'
)
    COMMENT '资金账户基础信息表'
    PARTITIONED BY (ds STRING)
    STORED AS PARQUET;

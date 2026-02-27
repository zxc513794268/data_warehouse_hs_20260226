--@author:   junpeng.quan
--@time:     2024/8/1 11:13
--@version:  1.0.0
--@desc:     
--@modify:   

USE sahm_ads;

DROP TABLE IF EXISTS `ads_sa_bss_report_client_master_data_df`;

CREATE TABLE `ads_sa_bss_report_client_master_data_df`
(
    `account_opening_date`              DATE COMMENT '开户日期',
    `client_code`                       VARCHAR(22) COMMENT 'account owner id + fund account',
    `client_id`                         BIGINT COMMENT '客户号',
    `fund_account`                      BIGINT COMMENT '资金账号',
    `sahm_id`                           BIGINT COMMENT '华盛号',
    `fund_account_type`                 VARCHAR(20) COMMENT '资金账号类型:Cash/Margin/Comprehensive',
    `product`                           VARCHAR(10) COMMENT '合约类型:FM/MU',
    `id`                                VARCHAR(20) COMMENT '身份证号码',
    `id_type`                           VARCHAR(10) COMMENT '身份证类型',
    `id_expiry_date`                    VARCHAR(10) COMMENT '证件到期日',
    `csd_account_number`                VARCHAR(30) COMMENT 'CSD账号',
    `name_arabic`                       VARCHAR(200) COMMENT '客户阿拉伯姓名',
    `eng_name`                          VARCHAR(200) COMMENT '客户英文名',
    `account_status`                    VARCHAR(20) COMMENT '客户状态',
    `fund_account_status`               VARCHAR(20) COMMENT '资金账号状态',
    `date_of_birth`                     VARCHAR(10) COMMENT '出生日期',
    `investor_type`                     VARCHAR(30) COMMENT '投资者类型',
    `nationality`                       VARCHAR(20) COMMENT '国籍',
    `gender`                            VARCHAR(10) COMMENT '性别',
    `init_risk`                         VARCHAR(10) COMMENT '初始评分等级',
    `finally_risk`                      VARCHAR(10) COMMENT '最终评分等级',
    `source_of_income`                  VARCHAR(300) COMMENT '收入来源',
    `opened_electronically_and_offline` VARCHAR(100) COMMENT '开户来源:0-线上开户,1-线下开户',
    `trade_limit_flag`                  VARCHAR(1000) COMMENT '账户限制',
    `fee_code`                          VARCHAR(20) COMMENT '费用串',
    `fee_effective_date`                VARCHAR(10) COMMENT '费用串生效日期',
    `investment_objective`              VARCHAR(200) COMMENT '投资目的',
    `created_by`                        VARCHAR(100) COMMENT '创建人',
    `updated_by`                        VARCHAR(100) COMMENT '更新人',
    `created_time`                      DATETIME COMMENT '创建时间',
    `updated_time`                      DATETIME COMMENT '更新时间'
) ENGINE=OLAP
PRIMARY KEY(`account_opening_date`, `client_code`)
COMMENT "sham报表-48号报表"
DISTRIBUTED BY HASH(`account_opening_date`, `client_code`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
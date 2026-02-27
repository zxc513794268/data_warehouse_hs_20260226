CREATE TABLE IF NOT EXISTS `sahm_ods`.`ods_hs_crm_money_sub_bank_account`
(
    `id`                  INT NOT NULL ,
    `member_id`           INT,
    `bank_type`           VARCHAR(60) COMMENT '银行类型["ANB":"Arab National Bank"]',
    `master_account_no`   VARCHAR(72) COMMENT '主账号，公司账号',
    `account_name_en`     VARCHAR(765) COMMENT '英文账户名',
    `account_name`        VARCHAR(765) COMMENT '阿语账户名',
    `fund_account`        VARCHAR(150) COMMENT '客户资金号',
    `account_no`          VARCHAR(384) COMMENT '子账户号',
    `short_account_no`    VARCHAR(192) COMMENT '虚拟子账号的短账号形式,一般为完整账号后15位,可为空',
    `currency_bit`        TINYINT COMMENT '子账号币种,[bit0:SAR;bit1:USD]',
    `features`            json COMMENT 'features',
    `features_version`    INT COMMENT 'features version',
    `flag_bit`            INT COMMENT 'Flag Bit[bit0:同步NCSD;]',
    `flag_version`        INT COMMENT 'flag Version',
    `status`              TINYINT COMMENT '状态[0无效，1有效]',
    `purpose_type`        TINYINT COMMENT '[1:入金;2:公司行动]',
    `opened_time`         DATETIME COMMENT '开通时间',
    `created_by`          VARCHAR(300),
    `created_date`        DATETIME,
    `updated_by`          VARCHAR(300),
    `updated_date`        DATETIME
)ENGINE=olap
PRIMARY KEY(`id`)
DISTRIBUTED BY HASH(`id`)
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
--@author:   junpeng.quan
--@time:     2024/7/31 20:47
--@version:  1.0.0
--@desc:     
--@modify:

DROP TABLE IF EXISTS `sahm_ads`.`ads_sa_email_open_account_list_df`;

CREATE EXTERNAL TABLE `sahm_ads`.`ads_sa_email_open_account_list_df`
(
    `sahm_id`                           BIGINT COMMENT '华盛号',
    `client_id`                         BIGINT COMMENT '客户号',
    `fund_account`                      BIGINT COMMENT '资金账号',
    `fund_account_type`                 STRING COMMENT '资金账号类型:Cash/Margin/Comprehensive',
    `product`                           STRING COMMENT '合约类型:FM/MU',
    `id`                                STRING COMMENT '身份证号码',
    `id_type`                           STRING COMMENT '身份证类型',
    `id_expiry_date`                    STRING COMMENT '证件到期日',
    `csd_account_number`                STRING COMMENT 'CSD账号',
    `name_arabic`                       STRING COMMENT '客户阿拉伯姓名',
    `eng_name`                          STRING COMMENT '客户英文名',
    `account_status`                    STRING COMMENT '客户状态',
    `fund_account_status`               STRING COMMENT '资金账号状态',
    `account_opening_data`              STRING COMMENT '开户日期',
    `date_of_birth`                     STRING COMMENT '出生日期',
    `investor_type`                     STRING COMMENT '投资者类型',
    `nationality`                       STRING COMMENT '国籍',
    `gender`                            STRING COMMENT '性别',
    `init_risk`                         STRING COMMENT '初始评分等级',
    `finally_risk`                      STRING COMMENT '最终评分等级',
    `source_of_income`                  STRING COMMENT '收入来源',
    `opened_electronically_and_offline` STRING COMMENT '开户来源:0-线上开户,1-线下开户',
    `trade_limit_flag`                  STRING COMMENT '账户限制',
    `fee_code`                          STRING COMMENT '费用串',
    `fee_effective_date`                STRING COMMENT '费用串生效日期',
    `investment_objective`              STRING COMMENT '投资目的',
    `created_by`                        STRING COMMENT '创建人',
    `updated_by`                        STRING COMMENT '更新人',
    `created_time`                      TIMESTAMP COMMENT '创建时间',
    `updated_time`                      TIMESTAMP COMMENT '更新时间'
)
    COMMENT 'VCFC Client Master Email'
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
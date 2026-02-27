USE sahm_dws;

DROP TABLE IF EXISTS dws_sas_pty_account_apply_info_df;

CREATE EXTERNAL TABLE `dws_sas_pty_account_apply_info_df`
(
    `member_id`                                    STRING COMMENT '用户ID',
    `hs_no`                                        STRING COMMENT '华盛号',
    `client_id`                                    STRING COMMENT '客户号',
    `account_owner_id`                             STRING COMMENT 'bss id',
    `opened_time`                                  STRING COMMENT '开户时间',
    `gender`                                       STRING COMMENT '性别',
    `birth_date`                                   STRING COMMENT '出生日期',
    `birth_date_hijri`                             STRING COMMENT '出生日期（回历）',
    `id_no_date`                                   STRING COMMENT '证件发行日期-公历DD/MM/YY',
    `id_no_date_hijri`                             STRING COMMENT 'I证件发行日期-回历DD/MM/YY',
    `id_no_end_date`                               STRING COMMENT 'ID证件到期',
    `id_no_end_date_hijri`                         STRING COMMENT 'ID证件到期-回历',
    `age`                                          STRING COMMENT '年龄',
    `country`                                      STRING COMMENT '国籍',
    `approximate_net_worth`                        STRING COMMENT '净值资产',
    `marital_status`                               STRING COMMENT '婚姻状态',
    `education_level`                              STRING COMMENT '学历',
    `industry`                                     STRING COMMENT '行业',
    `position_title`                               STRING COMMENT '职位',
    `duration_of_employment`                       STRING COMMENT '工作年限（年）',
    `approximate_annual_income`                    STRING COMMENT '年收入（SAR）',
    `source_of_income`                             STRING COMMENT '收入来源',
    `investment_knowledge_and_experience`          STRING COMMENT '投资知识/经验',
    `appetite_for_risk`                            STRING COMMENT '风险偏好',
    `investment_objective`                         STRING COMMENT '投资目标',
    `expected_investment_period`                   STRING COMMENT '预计投资时间',
    `have_professional_certificate`                STRING COMMENT '是否有专业证书',
    `professional_certificate`                     STRING COMMENT '专业证书',
    `loan_to_invested_money_ratio`                 STRING COMMENT '借贷投资比例（%）',
    `preferred_investment_assets`                  STRING COMMENT '首选资产',
    `foregin_currencies`                           STRING COMMENT '投资的其它外汇资产',
    `duration_of_investment_in_securities`         STRING COMMENT '证券交易年数',
    `margin_trade_times_5year`                     STRING COMMENT '过去5年中的Margin交易笔数',
    `have_traded_overseas_5year`                   STRING COMMENT '过去5年是否在海外交易证券',
    `overseas_traded_times_5year`                  STRING COMMENT '过去5年在海外交易笔数',
    `overseas_traded_country_5year`                STRING COMMENT '过去5年在海外交易国家',
    `have_stock_investment_experience`             STRING COMMENT '有无股票投资经验',
    `have_bond_investment_experience`              STRING COMMENT '有无债券投资经验',
    `have_fund_investment_experience`              STRING COMMENT '有无基金投资经验',
    `have_fx_or_derivatives_investment_experience` STRING COMMENT '有无外汇或衍生品投资经验',
    `fund_source_country`                          STRING COMMENT '财富来源国家',
    `init_risk`                                    STRING COMMENT 'CRA&EDD 最初评分等级',
    `finally_risk`                                 STRING COMMENT 'CRA&EDD 最终评分等级',
    `created_time`                                 STRING COMMENT '数据写入hive时间',
    `updated_time`                                 STRING COMMENT '数据写入hive时间'
)
    COMMENT '客户开户申请信息表'
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';

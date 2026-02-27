--@author:   junpeng.quan
--@time:     2024/7/18 16:23
--@version:  1.0.0
--@desc:     
--@modify:   

USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_email_business_situation_data_mi;

CREATE EXTERNAL TABLE `ads_sa_email_business_situation_data_mi`
(
    `init_month`                 STRING COMMENT '数据日期',
    `cur_reg_pnum`               BIGINT COMMENT '当月注册人数',
    `cur_open_pnum`              BIGINT COMMENT '当月开户人数',
    `cur_first_asset_in_pnum`    BIGINT COMMENT '当月首入资人数',
    `cur_first_asset_in_balance` DECIMAL(32, 9) COMMENT '当月首入资总额',
    `cur_asset_in_pnum`          BIGINT COMMENT '当月总入资人数',
    `cur_asset_in_balance`       DECIMAL(32, 9) COMMENT '当月总入资总额',
    `total_reg_pnum`             BIGINT COMMENT '累计注册人数',
    `total_open_pnum`            BIGINT COMMENT '累计开户人数',
    `total_asset_in_pnum`        BIGINT COMMENT '累计入资人数',
    `total_asset_in_balance`     DECIMAL(32, 9) COMMENT '累计入资金额',
    `chrun_asset_out_pnum`       BIGINT COMMENT '当月有出资行为并且期末净资产<10SAR以下人数',
    `churn_asset_out_balance`    DECIMAL(32, 9) COMMENT '当月流失客户当月出资总额',
    `total_asset_out_pnum`       BIGINT COMMENT '累计出资人数',
    `total_asset_out_balance`    DECIMAL(32, 9) COMMENT '累计出资总额',
    `effect_asset_pnum`          BIGINT COMMENT '当前有效客户-期末净资产>10SAR数',
    `effect_asset_balance`       DECIMAL(32, 9) COMMENT '当前有效资产总额',
    `created_by`                 STRING COMMENT '创建人',
    `updated_by`                 STRING COMMENT '更新人',
    `created_time`               TIMESTAMP COMMENT '创建时间',
    `updated_time`               TIMESTAMP COMMENT '更新时间',
    `total_income_settle`        DECIMAL(32, 9) COMMENT '截至当前总收入(包含结算费)'
)
    COMMENT 'SAHM经营月报表'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
--@author:   junpeng.quan
--@time:     2024/8/12 20:12
--@version:  1.0.0
--@desc:     
--@modify:

USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_email_client_income_1d_data_di;

CREATE EXTERNAL TABLE `ads_sa_email_client_income_1d_data_di`
(
    `init_date`     STRING COMMENT '交易录入日期',
    `trade_date`    STRING COMMENT '交易日期',
    `money_type`    STRING COMMENT '币种',
    `exchange_type` STRING COMMENT '市场',
    `entrust_cnt`   BIGINT COMMENT '委托单数量',
    `quantity`      DECIMAL(32, 9) COMMENT '成交量',
    `total_fee`     DECIMAL(32, 9) COMMENT '总收款费用',
    `fare0`         DECIMAL(32, 9) COMMENT '佣金',
    `fare1`         DECIMAL(32, 9) COMMENT '印花税',
    `fare2`         DECIMAL(32, 9) COMMENT '交易费',
    `fare3`         DECIMAL(32, 9) COMMENT '交易征费',
    `fare4`         DECIMAL(32, 9) COMMENT '待用1',
    `fare5`         DECIMAL(32, 9) COMMENT '待用2',
    `fare6`         DECIMAL(32, 9) COMMENT '待用3',
    `fare7`         DECIMAL(32, 9) COMMENT '待用4',
    `fare8`         DECIMAL(32, 9) COMMENT '待用5',
    `farex`         DECIMAL(32, 9) COMMENT '结算费(沙特:VAT)',
    `fare9`         DECIMAL(32, 9) COMMENT '',
    `fare0_actual`  DECIMAL(32, 9) COMMENT '实收佣金(备用)',
    `penalty`       DECIMAL(32, 9) COMMENT '美股融资收入:沙股融资Free Margin收入',
    `short_penalty` DECIMAL(32, 9) COMMENT '美股融券收入:沙股融资Murabaha收入',
    `to_usd_rate`   DECIMAL(32, 9) COMMENT '转USD汇率（账面汇率）',
    `created_time`  TIMESTAMP COMMENT '创建时间'
)
    COMMENT '邮件-客户收入日汇总数据'
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
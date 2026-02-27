--@author:   junpeng.quan
--@time:     2024/7/29 11:36
--@version:  1.0.0
--@desc:     
--@modify:   


DROP TABLE IF EXISTS sahm_ads.ads_sa_email_op_mkt_invited_his_wi;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_email_op_mkt_invited_his_wi
(
    `invite_num`             BIGINT COMMENT '邀请人数量',
    `reg_cnt`                BIGINT COMMENT '被邀注册人数',
    `open_cnt`               BIGINT COMMENT '被邀开户人数',
    `assets_in_cnt`          BIGINT COMMENT '被邀入资人数',
    `assets_valueable_cnt`   BIGINT COMMENT '被邀入资达标人数',
    `assets_out_cnt`         BIGINT COMMENT '被邀出金人数',
    `open_turn_ratio`        DECIMAL(32, 9) COMMENT '被邀注册-开户转化率',
    `asset_trun_ratio`       DECIMAL(32, 9) COMMENT '被邀开户-入资转化率',
    `asset_value_turn_ratio` DECIMAL(32, 9) COMMENT '被邀入资-入资达标转化率',
    `per_assets_in`          DECIMAL(32, 9) COMMENT '被邀请人-人均入资金额',
    `per_assets_out`         DECIMAL(32, 9) COMMENT '被邀请人-人均出金金额',
    `created_time`           TIMESTAMP COMMENT '数据创建时间'
)
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
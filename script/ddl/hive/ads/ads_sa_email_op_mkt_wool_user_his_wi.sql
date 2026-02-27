--@author:   junpeng.quan
--@time:     2024/7/29 11:36
--@version:  1.0.0
--@desc:     
--@modify:   


DROP TABLE IF EXISTS sahm_ads.ads_sa_email_op_mkt_wool_user_his_wi;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_email_op_mkt_wool_user_his_wi
(
    `member_id`              STRING COMMENT '用户id',
    `invited_status`         INT COMMENT '是否受邀人: 1- 是, 0-否',
    `inviter_status`         INT COMMENT '是否邀请人: 1- 是, 0-否',
    `invited_qualified_pnum` BIGINT COMMENT '邀请入金达标人数',
    `inviter_member_id`      STRING COMMENT '用户最新邀请人',
    `reg_date`               STRING COMMENT '注册时间',
    `open_date`              STRING COMMENT '开户时间',
    `assets_in_date`         STRING COMMENT '入资时间',
    `qualified_time`         STRING COMMENT '入资达标时间',
    `first_arrival_time`     STRING COMMENT '首次赠股到账时间',
    `first_trade_date`       STRING COMMENT '首次卖出赠股时间',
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
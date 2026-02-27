--@author:   junpeng.quan
--@time:     2024/7/29 11:36
--@version:  1.0.0
--@desc:     
--@modify:   


DROP TABLE IF EXISTS sahm_ads.ads_sa_email_op_mkt_inviter_penetration_his_wi;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_email_op_mkt_inviter_penetration_his_wi
(
    `tag`          STRING COMMENT '邀请节点标签:注册-reg,开户-open,入资-assets',
    `invite_num`   BIGINT COMMENT '邀请人数量',
    `reg_cnt`      BIGINT COMMENT '注册受邀人数',
    `open_cnt`     BIGINT COMMENT '开户受邀人数',
    `deposit_cnt`  BIGINT COMMENT '入资受邀人数',
    `created_time` TIMESTAMP COMMENT '数据创建时间'
)
    PARTITIONED BY (
        `ds` STRING)
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
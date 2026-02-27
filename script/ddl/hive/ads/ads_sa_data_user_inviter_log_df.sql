-- 邀请人邀请统计表
DROP TABLE IF EXISTS sahm_ads.ads_sa_data_user_inviter_log_df;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_user_inviter_log_df
(
    `inviter_be_invited` int COMMENT '邀请人是否被邀请，1： Y， 0：N',
    `inviter_id`         string COMMENT '邀请人ID',
    `reg_num`            int COMMENT '注册受邀人数',
    `open_cnt`           int COMMENT '开户受邀人数',
    `assets_in_cnt`      int COMMENT '入金受邀人数',
    `assets_in_standard` int COMMENT '入金达标人数'
)
    COMMENT '邀请人邀请统计表'
    row FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    stored as INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_user_inviter_log_df';
CREATE TABLE IF NOT EXISTS sahm_ads.ads_sa_data_user_inviter_log_df
(
    `inviter_be_invited` int(2) COMMENT '邀请人是否被邀请，1： Y， 0：N',
    `inviter_id`         bigint(20) COMMENT '邀请人ID',
    `reg_num`            int(8) COMMENT '注册受邀人数',
    `open_cnt`           int(8) COMMENT '开户受邀人数',
    `assets_in_cnt`      int(8) COMMENT '入金受邀人数',
    `assets_in_standard` int(8) COMMENT '入金达标人数'
) ENGINE=OLAP
PRIMARY KEY(`inviter_be_invited`, `inviter_id`)
COMMENT "邀请人邀请统计表"
DISTRIBUTED BY HASH(`inviter_id`) BUCKETS 3
;
-- 受邀人日志表
DROP TABLE IF EXISTS sahm_ads.ads_sa_data_user_invite_relation_data_di;
CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_user_invite_relation_data_di
(
    `inviter_be_invited`    int COMMENT '邀请人是否被邀请',
    `inviter_from_channel`  string COMMENT '邀请人被邀请渠道号',
    `inviter_id`            string COMMENT '邀请人Id',
    `inviter_code`          string COMMENT '邀请人的码',
    `source_type`           int COMMENT '来源类型[1:链接邀请码,2:手填邀请码,3:顺延邀请关系]',
    `invited_node`          int COMMENT '受邀节点[1:注册,2:开户,3:转入资产]',
    `activity_id`           bigint COMMENT '活动id',
    `activity_channel`      string COMMENT '活动渠道号',
    `invited_id`            string COMMENT '受邀人ID',
    `invited_date`          string COMMENT '受邀人被邀请最早节点日期',
    `invited_node_set`      array<int> COMMENT '受邀人被邀请人邀请的节点',
    `invited_node_set_all`  map<string, string> COMMENT '受邀人所有被邀请的节点',
    `be_invited_way`        int COMMENT '受邀人被邀请方式, 1: 邀请链接注册, 2: 邀请码注册, 3: 开户填码, 4: 入资填码',
    `invited_is_first_open` int COMMENT '受邀人是否首次开户',
    `invited_is_reg`        int COMMENT '受邀人是否当日注册[0: N, 1:Y]',
    `invited_is_open_sa`    int COMMENT '受邀人是否当日开沙户[0: N, 1:Y]',
    `invited_is_open_us`    int COMMENT '受邀人是否当日开美户[0: N, 1:Y]',
    `invited_is_assets_in`  int COMMENT '受邀人当日是否首转入资产[0: N, 1:Y]',
    `invited_assets_in_num` decimal(32, 9) COMMENT '受邀人首转入资产数',
    `invited_is_trade`      int COMMENT '受邀人当日是否为首交易[0: N, 1:Y]'
)
    COMMENT '受邀人日志表'
    PARTITIONED by (
        `ds` string COMMENT '分区字段(yyyy-MM-dd)')
    row FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    stored as INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3a://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_data_user_invite_relation_data_di';
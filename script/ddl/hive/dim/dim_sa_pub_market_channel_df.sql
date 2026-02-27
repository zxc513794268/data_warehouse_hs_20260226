CREATE EXTERNAL TABLE `sahm_dim.dim_sa_pub_market_channel_df`
(
    `sell_channel`         string COMMENT '渠道号',
    `channel_name`         string COMMENT '渠道名称',
    `channel_type`         string COMMENT '渠道类型',
    `district`             string COMMENT '地区',
    `department`           string COMMENT '部门',
    `mask_id`              string COMMENT 'MASKID',
    `code`                 string COMMENT '邀请码',
    `channel_level`        string COMMENT '渠道等级',
    `parent_id1`           string COMMENT '一级父渠道号',
    `parent_id1_name`      string COMMENT '一级父渠道名',
    `parent_id2`           string COMMENT '二级父渠道号',
    `parent_id2_name`      string COMMENT '二级父渠道名',
    `parent_id3`           string COMMENT '三级父渠道号',
    `parent_id3_name`      string COMMENT '三级父渠道名',
    `channel_updated_by`   string COMMENT '渠道更新人',
    `channel_updated_time` string COMMENT '渠道更新时间',
    `channel_created_by`   string COMMENT '渠道创建人',
    `channel_created_time` string COMMENT '渠道创建时间',
    `created_time`         string COMMENT '创建时间',
    `updated_time`         string COMMENT '更新时间'
)
    COMMENT '渠道维度表'
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
    LOCATION
        's3a://sa-hs-onedata-feature/batch/sahm_dim/dim_sa_pub_market_channel_df';
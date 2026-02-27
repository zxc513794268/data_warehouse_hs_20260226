CREATE TABLE `sahm_ads`.`ads_sa_data_member_invited_activity_data_df` (
     init_date              DATE          COMMENT  '数据日期'
    ,member_id              BIGINT        COMMENT  '受邀用户id'
    ,inviter_member_id      BIGINT        COMMENT  '邀请人用户ID'
    ,source_type            INT           COMMENT  '来源类型[1:链接邀请码,2:手填邀请码,3:顺延邀请关系]'
    ,invited_node           INT           COMMENT  '受邀节点[1:注册,2:开户,3:转入资产]'
    ,inviter_code           VARCHAR(50)   COMMENT  '邀请人的码'
    ,source                 INT           COMMENT  '数据来源'
    ,invited_reg_date       STRING        COMMENT  '邀请注册日期'
    ,created_by             VARCHAR(50)   COMMENT  '创建人'
    ,updated_by             VARCHAR(50)   COMMENT  '更新人'
    ,created_time           DATETIME      COMMENT  '创建时间'
    ,updated_time           DATETIME      COMMENT  '更新时间'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`)
COMMENT "data看板-邀请活动数据"
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);
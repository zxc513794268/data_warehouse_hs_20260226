CREATE TABLE `sahm_ads`.`ads_sa_data_member_appsflyer_only_install_df` (
     `init_date`         DATE          COMMENT  '数据日期(也是事件日期)'
    ,`appsflyer_id`      varchar(200)  COMMENT  'appsflyerID'
    ,`member_id`         BIGINT        COMMENT  '用户ID(激活事件为空)'
    ,`channel_id`        BIGINT        COMMENT  '渠道id'
    ,`ad_partner`        varchar(200)  COMMENT  'media_source'
    ,`ad_campaign`       varchar(200)  COMMENT  'campaign'
    ,`ad_agency`         varchar(200)  COMMENT  'partner'
    ,`ad_campaign_id`    varchar(200)  COMMENT  'campaign_id'
    ,`install_time`      DATETIME      COMMENT  '激活事件时间'
    ,`created_by`        varchar(20)   COMMENT  '创建人'
    ,`updated_by`        varchar(20)   COMMENT  '更新人'
    ,`created_time`      DATETIME      COMMENT  '创建时间'
    ,`updated_time`      DATETIME      COMMENT  '更新时间'
    ,`network_account_id` varchar(200) COMMENT '网络账号ID：广告主在广告平台的账号ID（用于关联后台数据）'
    ,`country_code` varchar(200) COMMENT 'ISO 3166 (alpha-2)中的国家代码，如US、CN'
    ,`adset_id`    varchar(1000)  COMMENT  '广告组id'
) ENGINE=OLAP
DUPLICATE KEY(`init_date`)
COMMENT "Data展业报表--AF广告数据的所有终端激活情况"
PARTITION BY RANGE(`init_date`)(
    START ("2023-10-01") END ("2024-10-28") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(init_date) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);

CREATE TABLE sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df (
                                                                    `id` int NOT NULL COMMENT "PK",
                                                                    `member_id` int NULL COMMENT "用户ID",
                                                                    `node_type` tinyint NULL COMMENT "归因节点类型 [0:最终归因,1:注册,2:登录转绑,3:开户,4:入资产,31:开户-SA,32:开户-US]",
                                                                    `channel_id` bigint NULL COMMENT "匹配的渠道号",
                                                                    `ad_event` tinyint NULL COMMENT "广告事件 [1:注册,2:开户,3:回流,4:入资]",
                                                                    `ad_partner` varchar(100) NULL COMMENT "对应媒体Media_Source",
                                                                    `ad_agency` varchar(100) NULL COMMENT "对应代理商partner",
                                                                    `ad_campaign_id` varchar(100) NULL COMMENT "对应广告系列ID",
                                                                    `ad_network_account_id` varchar(100) NULL COMMENT "对应AF账号ID",
                                                                    `ad_set_id` varchar(1000) NULL COMMENT "对应广告组ID",
                                                                    `appsflyer_id` varchar(200) NULL COMMENT "AF 广告ID，冗余来追查历史数据",
                                                                    `details` json NULL COMMENT "完整的广告信息",
                                                                    `deleted` tinyint NULL COMMENT "作废/删除 0:false,1:true",
                                                                    `created_by` varchar(64) NULL COMMENT "创建人",
                                                                    `created_time` datetime NULL COMMENT "创建时间",
                                                                    `updated_by` varchar(64) NULL COMMENT "更新人",
                                                                    `updated_time` datetime NULL COMMENT "更新时间"
) ENGINE=OLAP
PRIMARY KEY(`id`)
COMMENT "归因节点关联广告信息表"
DISTRIBUTED BY HASH(`id`) BUCKETS 3
PROPERTIES (
"replication_num" = "3"
, "in_memory" = "false"
, "storage_format" = "DEFAULT"
, "enable_persistent_index" = "true"
, "compression" = "LZ4"
);
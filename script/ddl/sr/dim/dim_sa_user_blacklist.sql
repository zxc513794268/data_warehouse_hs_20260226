-- #!/usr/bin/python
-- # -*- coding: utf-8 -*-
-- #**************************************************************************************************
/*
set_type枚举类型：
 1-sahm预热注册邀请黑名单(/sa/inviteActivity/inviteRankQuery)
 2-sahm预热开户邀请黑名单(/sa/inviteActivity/inviteRankQuery)
 3-sahm预热入金黑名单(/sa/inviteActivity/inviteRankQuery,/sa/activity/invitation/ranking/queryInfo)
 4-sahm周年庆黑名单(/sa/activity/invitation/anniversary/pointRankQuery,/sa/activity/invitation/anniversary/drawPrizeQuery)
 5-sahm邀请入资达标1k黑名单(/sa/activity/invitation/ranking/queryReach1kRank)
 */
-- # **************************************************************************************************
create table `sahm_dim`.`dim_sa_user_blacklist`(
    member_id bigint NOT NULL COMMENT "用户ID",
    set_type tinyint NOT NULL default '0' COMMENT "定义类型:0-未定义,1-sahm预热邀请黑名单",
    set_comment varchar(200)   COMMENT "定义类型说明",
    account_owner_id bigint COMMENT "客户ID",
    start_date date COMMENT "开始日期",
)ENGINE=OLAP
PRIMARY KEY(`member_id`,`set_type`)
COMMENT "sahm用户黑名单"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "false",
"compression" = "LZ4"
);
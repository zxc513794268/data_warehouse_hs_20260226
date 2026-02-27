-- #!/usr/bin/python
-- # -*- coding: utf-8 -*-
-- #**************************************************************************************************
-- # Program Name          : mv_ads_invited_anniversary_point_rank
-- # Program Version       : V1.00
-- # Function Description  : 排行榜单
-- # Business Description  : sahm活动排行榜单
-- # Parameter Description :
-- # Execution Frequency   ：同步物化视图
-- # Author                : Byron.wu
-- # Create Date           : 2025-05-26
-- # Data Source           :(sahm当前刷新时间设置的是北京时间)
-- # LOG                   :
-- # 基表数据有变化需初始化    :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_invited_anniversary_point_rank ;
-- # **************************************************************************************************

DROP MATERIALIZED VIEW if exists sahm_ads.mv_ads_invited_anniversary_point_rank;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_invited_anniversary_point_rank
(
    `member_id`                         COMMENT  '邀请人用户ID'
    ,`activity_id`                      COMMENT  '活动id'
    ,`rank_no`                          COMMENT  '活动邀请积分排名'
    ,`invite_point`                     COMMENT  '邀请积分'
    ,`last_time`                        COMMENT  '达成积分的时间'
    ,`updated_time`                     COMMENT  '刷新时间'
)
COMMENT "周年庆/宰牲节--邀请转入资产1000SAR活动的积分排行榜"
DISTRIBUTED BY HASH(`activity_id`,`member_id`) BUCKETS 1
REFRESH ASYNC EVERY (interval 1 minute)
AS
SELECT
t.member_id
,t.activity_id
,row_number() over(partition by t.activity_id order by t.invite_point desc,t.last_time,t.member_id) as rank_no
,t.invite_point
,t.last_time
,now()                         AS updated_time
FROM
(
SELECT
member_id
,activity_id
,count(1) as invite_point
,max(created_time) as last_time
FROM  sahm_ods.ods_hs_activity_activity_member_reward
where deleted = 0
and source_type = 1
and coalesce(get_json_string(PARSE_JSON(`features`),'$.memberRoleType'),'') = 1
and created_time>='2025-05-29 00:00:00' and created_time<='2025-06-30 23:59:59'
group by member_id ,activity_id
) t
left join sahm_ods.ods_hs_member_member b
on t.member_id = b.id
LEFT JOIN
(
        SELECT  member_id
        FROM sahm_dim.dim_sa_user_blacklist
        WHERE set_type = 4 -- 周年庆活动黑名单
) ub
ON t.member_id = ub.member_id
where ub.member_id is null and coalesce(b.status,1)=1
order by t.activity_id,t.member_id,rank_no
;
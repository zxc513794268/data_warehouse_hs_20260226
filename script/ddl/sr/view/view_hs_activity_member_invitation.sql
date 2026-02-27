
-- #!/usr/bin/python
-- # -*- coding: utf-8 -*-
-- #**************************************************************************************************
-- # Program Name          : view_hs_activity_member_invitation
-- # Program Version       : V2.00
-- # Function Description  : 排行榜单
-- # Business Description  : sahm活动邀请排行榜单
-- # Parameter Description :
-- # Execution Frequency   ：同步物化视图
-- # Author                : Byron.wu
-- # Create Date           : 2025-07-15
-- # Data Source           :
-- # LOG                   : 2025-07-15索引优化
-- # 基表数据有变化需初始化    :REFRESH  MATERIALIZED VIEW sahm_dwd.view_hs_activity_member_invitation ;
-- # **************************************************************************************************
CREATE MATERIALIZED VIEW sahm_dwd.view_hs_activity_member_invitation
(
    `activity_id`                       COMMENT  '活动id'
    ,`inviter_member_id`                COMMENT  '邀请人用户ID'
    ,`rank_no`                          COMMENT  '活动邀请人数排名'
    ,`invite_number`                    COMMENT  '邀请总人数'
    ,`updated_time`                     COMMENT  '刷新时间'
)
COMMENT "邀请成功人数&排名统计"
DISTRIBUTED BY HASH(activity_id) BUCKETS 1
REFRESH ASYNC
AS
SELECT 
t.activity_id
,t.inviter_member_id  
,row_number() OVER (PARTITION BY t.activity_id ORDER BY t.invite_number DESC,t.last_invite_time ASC,t.inviter_member_id ASC ) AS rank_no 
,t.invite_number 
,now() AS updated_time 
FROM 
(
SELECT a.inviter_member_id 
,a.activity_id 
,MAX(a.created_time) AS last_invite_time 
,COUNT(DISTINCT a.member_id) AS invite_number 
FROM sahm_ods.ods_hs_activity_member_invitation AS a 
LEFT  JOIN sahm_ods.ods_hs_member_member AS b 
ON a.member_id = b.id 
LEFT  JOIN sahm_dim.dim_sa_user_blacklist AS c ON (a.inviter_member_id = c.member_id) AND (c.set_type = 1) 
LEFT  JOIN sahm_dim.dim_sa_user_blacklist AS d ON (a.inviter_member_id = d.member_id) AND (d.set_type = 2) 
LEFT  JOIN sahm_dim.dim_sa_user_blacklist AS f ON (a.inviter_member_id = f.member_id) AND (f.set_type = 3) 
WHERE ((((a.status = 1) AND (a.deleted = 0)) AND ((a.flag_bit & 2) = 0)) AND ((coalesce(b.status
, 1)) = 1)) AND ((coalesce(c.set_type, d.set_type, f.set_type, 0)) = 0) 
GROUP BY a.inviter_member_id ,a.activity_id 
) t 
ORDER BY t.activity_id ASC
, t.inviter_member_id ASC
, rank_no ASC; 
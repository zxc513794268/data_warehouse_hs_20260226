DROP MATERIALIZED VIEW if exists sahm_ads.view_ads_invited_depost_standard_day_data;
CREATE MATERIALIZED VIEW `sahm_ads`.`view_ads_invited_depost_standard_day_data`
(
    `init_date`                         COMMENT  "达标日期"
    ,`inviter_member_id`                COMMENT  '邀请人用户ID'
    ,`activity_id`                      COMMENT  '活动id'
    ,`invited_num`                      COMMENT  '邀请入金达标人数'
    ,`total_value`                      COMMENT  '邀请入金达标奖励价值'
    ,`last_qualified_time`              COMMENT  '最近邀请入金达标时间'
    ,`order_no`                         COMMENT  '受邀用户群中完成的最新任务阶段序号'
    ,`updated_time`                     COMMENT  '刷新时间'
)
COMMENT "邀请成功入金达标人数&奖励价值统计"
DISTRIBUTED BY HASH(`init_date`)
REFRESH ASYNC
AS
SELECT  mitl.qualified_date           AS init_date
       ,mi.inviter_member_id
       ,mi.activity_id
       ,COUNT(distinct mi.member_id)  AS invited_num
       ,round(sum(coalesce(IF(icsy.money_type='USD',3.75*icsy.amount,icsy.amount),IF(icsn.money_type='USD',3.75*icsn.amount,icsn.amount),0)),0) as total_value
       ,MAX(mitl.qualified_time)      AS last_qualified_time
       ,MAX(order_no)                 AS order_no
       ,now()                         AS updated_time
FROM
(
	SELECT distinct member_id
	       ,inviter_member_id
	       ,activity_id
           ,get_json_string(features,'$.crowdStrategyId') as crowdStrategyId
	FROM sahm_ods.ods_hs_activity_member_invitation
	WHERE deleted = 0 -- 未删除
	AND invited_node = 3 -- 入金节点
) mi
INNER JOIN
(
    SELECT member_id
         ,task_id
         ,qualified_time
         ,qualified_date
         ,order_no
    from
    (
        SELECT  ml.member_id
               ,ml.task_id
               ,ml.qualified_time
               ,iti.order_no
               ,row_number() over(partition by ml.member_id order by iti.order_no desc) as rn
               ,date_format(ml.qualified_time,'%Y-%m-%d') AS qualified_date
        FROM sahm_ods.ods_hs_activity_member_invite_task_log ml
        LEFT JOIN
       (
         Select
             distinct
       	     id
             ,order_no
         from sahm_ods.ods_hs_activity_invite_task_info
         where biz_type = 3
       ) iti
       on ml.task_id=iti.id
        WHERE ml.status = 1 -- 有效
        AND ml.task_type = 3 -- 转入资产
        AND ml.qualified = 1 -- 是否达标
        AND ml.member_role_type = 2 -- 受邀人
        AND ml.qualified_time is not null
     ) invite_rank
    where invite_rank.rn=1
) mitl
ON mi.member_id = mitl.member_id
LEFT JOIN
(
    SELECT
    	id
        ,get_json_string(PARSE_JSON(rule_context),'$.inviter.unit') as money_type
    	,cast(get_json_string(PARSE_JSON(rule_context),'$.inviter.amount') as decimal(32,7)) as amount
    FROM sahm_ods.ods_hs_activity_inviter_crowd_strategy
) icsy
on mi.crowdStrategyId=icsy.id
LEFT JOIN
(
    SELECT
    	activity_id
        ,get_json_string(PARSE_JSON(rule_context),'$.inviter.unit') as money_type
    	,cast(get_json_string(PARSE_JSON(rule_context),'$.inviter.amount') as decimal(32,7)) as amount
    FROM sahm_ods.ods_hs_activity_inviter_crowd_strategy
    where status=1 and deleted=0
    and crowd_type=0
) icsn
on mi.activity_id=icsn.activity_id
LEFT JOIN
(
	SELECT  member_id
	FROM sahm_dim.dim_sa_user_blacklist
	WHERE set_type = 3 -- 邀请活动排行榜黑名单
) ub
ON mi.inviter_member_id = ub.member_id
WHERE ub.member_id is null
GROUP BY  mitl.qualified_date
         ,mi.inviter_member_id
         ,mi.activity_id;
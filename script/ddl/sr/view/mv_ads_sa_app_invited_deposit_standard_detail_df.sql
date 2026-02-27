-- #**************************************************************************************************
-- # Program Name          : mv_ads_sa_app_invited_deposit_standard_detail_df
-- # Program Version       : V1.00
-- # Function Description  : sahm_ads
-- # Business Description  : sahm app 使用数据
-- # Parameter Description : 用户累计入资达标情况历史数据物化视图
-- # Execution Frequency   ： minute(sahm SR当前刷新设置的时间是按北京时间刷新)
-- # Author                : byron.wu
-- # Create Date           : 2025-07-24
-- # 基表数据有变化需初始化  :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_sa_app_invited_deposit_standard_detail_df;
-- # **************************************************************************************************
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_sa_app_invited_deposit_standard_detail_df
(
    standard_date       COMMENT '受邀用户入资达标(>=1000SAR)日期'
    ,invite_date        COMMENT '邀请入资关系绑定日期'
    ,inviter_member_id  COMMENT '邀请人用户ID'
    ,activity_id        COMMENT '活动ID'
    ,invite_num         COMMENT '受邀用户数量'
    ,last_standard_time COMMENT '分组内最后一个受邀用户入资达标(>=1000SAR)时间,秒级'
    ,create_time        COMMENT '数据加载时间'
) comment 'sahm地区邀请累计入资达标用户数量排行详情'
DISTRIBUTED BY HASH(`standard_date`,`invite_date`) BUCKETS 1
REFRESH ASYNC START('2025-07-31 05:04:00')  EVERY (interval 5 minute)
AS
select
    coalesce(t2.standard_date,t3.standard_date)       as standard_date
    ,t.invite_date                                    as invite_date
    ,t.inviter_member_id                              as inviter_member_id
    ,t.activity_id                                    as activity_id
    ,count(distinct t.member_id)                      as invite_num
    ,max(coalesce(t2.standard_time,t3.standard_time)) as last_standard_time
    ,current_timestamp()                              as create_time
from
(
    SELECT
        inviter_member_id
        ,member_id
        ,activity_id
        ,date(min(created_time)) as invite_date
    FROM sahm_ods.ods_hs_activity_member_invitation
    where deleted = 0 -- 未删除
    AND invited_node = 3 -- 入金节点邀请
    and created_time>='2025-08-01 00:00:00'  -- 默认日期2025-08-01
    group by inviter_member_id,member_id,activity_id
) t
LEFT JOIN
(
        SELECT  member_id
        ,start_date
        FROM sahm_dim.dim_sa_user_blacklist
        WHERE set_type = 5 -- 邀请入资达标1k黑名单
) ub
ON t.inviter_member_id = ub.member_id
left join sahm_ads.mv_ads_sa_deposit_standard_data_di_history t2 on t.member_id=t2.member_id
left join
(
    SELECT  member_id
           ,DATE(MIN(case WHEN in_balance >= 1000 THEN end_date end )) as standard_date
           ,MIN(case WHEN in_balance >= 1000 THEN end_date end ) as standard_time
    FROM
    (
        SELECT  member_id
                ,end_date
                ,SUM(add_amount_sar) over(partition by member_id ORDER BY end_date) AS in_balance
        FROM (
        select member_id,standard_time as end_date,cum_in_balance  as add_amount_sar
        from sahm_ads.mv_ads_sa_deposit_standard_data_di_history
        where is_standard=0
        union all
        select member_id,end_date,add_amount_sar
        from sahm_dwd.dwd_sa_money_deposit_and_withdraw
        where date(end_date)=current_date
        and binlog_type IN (1, 3) and ((charge_type<>3 and status=2) or (charge_type = 3 and status in (2,5)))
        )  t
    ) st
    GROUP BY  member_id
) t3 on t.member_id=t3.member_id
where (ub.member_id is null and coalesce(t2.standard_date,t3.standard_date) is not null)
OR (ub.member_id is not null and coalesce(t2.standard_date,t3.standard_date)<=coalesce(ub.start_date,''))
group by coalesce(t2.standard_date,t3.standard_date),t.invite_date,t.inviter_member_id,t.activity_id
order by standard_date,invite_date,inviter_member_id;
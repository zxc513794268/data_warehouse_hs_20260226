-- #**************************************************************************************************
-- # Program Name          : mv_ads_sa_deposit_standard_data_di_history
-- # Program Version       : V1.00
-- # Function Description  : sahm_ads
-- # Business Description  : sahm app 使用数据
-- # Parameter Description : 用户累计入资达标情况历史数据物化视图
-- # Execution Frequency   ：DAY(sahm SR当前刷新设置的时间是按北京时间刷新)
-- # Author                : byron.wu
-- # Create Date           : 2025-07-24
-- # 基表数据有变化需初始化  :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_sa_deposit_standard_data_di_history;
-- # **************************************************************************************************
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_sa_deposit_standard_data_di_history
(
    member_id comment '用户ID'
    ,standard_date comment '达标日期'
    ,is_standard comment '累计入资1k SAR是否达标:1-是，0-否'
    ,standard_time comment '首次达标时间'
    ,cum_in_balance comment '累计入资金额'
    ,create_time comment '数据加载时间'
)
COMMENT "用户累计入资1k sar达标数据物化视图"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
REFRESH ASYNC START('2025-07-31 05:00:02')  EVERY (interval 1 day)
AS
select
    member_id
    ,date(standard_time) as standard_date
    ,case when standard_time is not null then 1 else 0 end as is_standard
    ,standard_time
    ,cum_balance
    ,now()
from
(
SELECT  member_id
       ,MIN(case WHEN in_balance >= 1000 THEN end_date end ) as standard_time
       ,max(in_balance)  as cum_balance
FROM
(
    SELECT  member_id
            ,end_date
            ,SUM(add_amount_sar) over(partition by member_id ORDER BY end_date) AS in_balance
    FROM sahm_dwd.dwd_sa_money_deposit_and_withdraw
    WHERE date(end_date)<current_date
    and binlog_type IN (1, 3) and ((charge_type<>3 and status=2) or (charge_type = 3 and status in (2,5)))
) t
GROUP BY  member_id
) st;
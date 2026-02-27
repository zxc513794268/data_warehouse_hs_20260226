--@author:   lin.geng
--@time:     2025.11.01
--@version:  1.0.0
--@desc:     沙特出入金任务处理时效--表格4-用户出资状态-处理记录
--@modify:


-- 出金表 status [0待处理，1处理中，2已处理，3已撤销，4已驳回, 5:已提交,6:已废弃]
WITH dates as (
    select 0 as seq union all select 1 as seq union all select 2 as seq union all select 3 as seq union all select 4 as seq union all select 5 as seq
    union all select 6 as seq union all select 7 as seq union all select 8 as seq union all select 9 as seq union all select 10 as seq
    union all select 11 as seq union all select 12 as seq union all select 13 as seq union all select 14 as seq union all select 15 as seq
    union all select 16 as seq union all select 17 as seq union all select 18 as seq union all select 19 as seq union all select 20 as seq
    union all select 21 as seq union all select 22 as seq union all select 23 as seq union all select 24 as seq union all select 25 as seq
    union all select 26 as seq union all select 27 as seq union all select 28 as seq union all select 29 as seq union all select 30 as seq
    union all select 31 as seq union all select 32 as seq union all select 33 as seq union all select 34 as seq union all select 35 as seq
    union all select 36 as seq union all select 37 as seq union all select 38 as seq union all select 39 as seq union all select 40 as seq
),
     date_diff_calc AS (
         SELECT
             id,
             status as old_status,
             node_code,
             case when status in (0,1) and node_code = '400401' then 0
                  when status in (0,1) and node_code = '400402' then 1
                  else status
                 end as status,
             to_date(created_date) as created_date,
             to_date(end_date) as end_date,
             datediff(to_date(ifnull(end_date,'{{ next_ds }}')), to_date(created_date)) as calendar_days
         FROM sahm_ods.ods_hs_crm_money_member_money_withdraw
         where to_date(created_date) >= concat(substr('{{ next_ds }}',1,7),'-01')
           --and to_date(created_date) <= '{{ next_ds }}'
           and status not in (5,6)
     ),
     date_series AS (
         SELECT
             id,
             old_status,
             node_code,
             status,
             created_date,
             end_date,
             calendar_days,
             date_add(to_date(created_date), t2.seq) as calc_date
         FROM date_diff_calc t1
                  left join dates t2
                            on 1=1
         where calendar_days>=seq
     ),
     business_days AS (
         SELECT
             id,
             status,
             created_date,
             end_date,
             calendar_days,
             COUNT(CASE WHEN created_date != calc_date and (dayofweek(calc_date) NOT IN (6, 7) or calc_date = end_date) THEN 1 END) as business_diff_days
         FROM date_series
         GROUP BY id,status,created_date, end_date,calendar_days
     )
SELECT
    '出金' as `类型`,
    '{{ next_ds }}' as `日期`,
    case when status = 0 then '待处理-初审'
         when status = 1 then '待处理-二审'
         when status = 2 then '已处理'
         when status = 3 then '已撤销'
         when status = 4 then '已驳回'
         when status = 5 then '已提交'
         when status = 6 then '入废弃'
         else '未知'
        end as `状态按照创建时间统计`,
    count(1) as `合计`,
    SUM(CASE WHEN business_diff_days = 0 THEN 1 ELSE 0 END) AS `当天`, --same_day_cnt,
    SUM(CASE WHEN business_diff_days = 1 THEN 1 ELSE 0 END) AS `1天`, --diff_1d_cnt,
    SUM(CASE WHEN business_diff_days = 2 THEN 1 ELSE 0 END) AS `2天`, --diff_2d_cnt,
    SUM(CASE WHEN business_diff_days = 3 THEN 1 ELSE 0 END) AS `3天`, --diff_3d_cnt,
    SUM(CASE WHEN business_diff_days > 3 THEN 1 ELSE 0 END) AS `3天以上合计`,
    SUM(CASE WHEN business_diff_days >= 4 and business_diff_days <= 10 THEN 1 ELSE 0 END) AS `4-10天`,
    SUM(CASE WHEN business_diff_days >= 11 and business_diff_days <= 20 THEN 1 ELSE 0 END) AS `11-20天`,
    SUM(CASE WHEN business_diff_days > 20 THEN 1 ELSE 0 END) AS `20天以上` --diff_gt20d_cnt
FROM business_days
GROUP BY status order by `状态按照创建时间统计`
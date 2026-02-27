
--@author:   lin.geng
--@time:     2025.11.01
--@version:  1.0.0
--@desc:     沙特出入金任务处理时效--表格1-用户入金状态-处理记录
--@modify:

--`status` tinyint NOT NULL DEFAULT '0' COMMENT '[0:待处理;1:处理中;2:已到账;3:已退款;4:已驳回;5:已虚增未到账;6:入金失败;7:已驳回待退款]',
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
             t1.id,
             if(t1.charge_type = 2, 'apple_pay', '子账户') as charge_type,
             t1.status,
             t1.funds_direction,
             to_date(t1.created_date) as created_date,
             to_date(t2.actual_complete_time) as actual_complete_time_arrive,
             to_date(t3.end_date) as actual_complete_time_refund,
             case when t1.funds_direction = 1 then to_date(ifnull(t2.actual_complete_time,'{{ next_ds }}')) when t1.funds_direction = 2 then to_date(ifnull(t3.end_date,'{{ next_ds }}')) else '{{ next_ds }}' end as actual_complete_time,
             datediff( (case when t1.funds_direction = 1 then to_date(ifnull(t2.actual_complete_time,'{{ next_ds }}')) when t1.funds_direction = 2 then to_date(ifnull(t3.end_date,'{{ next_ds }}')) else '{{ next_ds }}' end), to_date(t1.created_date)) as calendar_days
         from sahm_ods.ods_hs_crm_money_broker_bank_arrival_record t1
         left join (select arrival_record_id,max(actual_complete_time) as actual_complete_time from sahm_ods.ods_hs_crm_money_member_money_deposit group by arrival_record_id) t2
         on t1.id = t2.arrival_record_id
         left join (select arrival_record_id,max(end_date) as end_date from sahm_ods.ods_hs_crm_money_member_arrival_refund group by arrival_record_id) t3
         on t1.id = t3.arrival_record_id
         where to_date(t1.created_date)  >= concat(substr('{{ next_ds }}',1,7),'-01')
           --and to_date(t1.created_date)  <= '{{ next_ds }}'
           and t1.funds_direction not in (3)
           and t1.charge_type not in (2)
     ),
     date_series AS (
         SELECT
             id,
             charge_type,
             status,
             funds_direction,
             created_date,
             actual_complete_time,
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
             charge_type,
             status,
             funds_direction,
             created_date,
             actual_complete_time,
             calendar_days,
             COUNT(CASE WHEN created_date != calc_date and (dayofweek(calc_date) NOT IN (6, 7) or calc_date = actual_complete_time) THEN 1 END) as business_diff_days
         FROM date_series
         GROUP BY id,charge_type,status,funds_direction,created_date, actual_complete_time,calendar_days
     )
SELECT
    '入金' as `类型`,
    '{{ next_ds }}' as `日期`,
    case when status = 0 and funds_direction = 0 then '待处理'
         when status = 1 and funds_direction = 1 then '入金中'
         when status = 1 and funds_direction = 2 then '退款中'
         when status = 2 and funds_direction = 1 then '已入金'
         when status = 2 and funds_direction = 2 then '已退款'
         else concat(status,'#',funds_direction)
        end as `状态按照创建时间统计`,
    charge_type as `入金类型`,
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
GROUP BY charge_type,status,funds_direction order by `入金类型`,`状态按照创建时间统计`

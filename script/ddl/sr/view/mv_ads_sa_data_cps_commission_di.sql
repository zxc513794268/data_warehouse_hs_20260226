-- #!/usr/bin/python
-- # -*- coding: utf-8 -*-
-- #**************************************************************************************************
-- # Program Name          : mv_ads_sa_data_cps_commission_di
-- # Program Version       : V1.00
-- # Function Description  : ads_user_profile
-- # Business Description  : sahm 用户标签--交易信息
-- # Parameter Description : 物化视图,分区视图，每次自动刷新包含当月月份以前的2个自然月分区的数据。
-- # Execution Frequency   ：DAY
-- # Author                : Byron.wu
-- # Create Date           : 2024-06-06
-- # Data Source           :(sahm当前刷新时间设置的是北京时间)
-- # LOG                   :
-- # 基表数据有变化需初始化    :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_sa_data_cps_commission_di ;
-- # **************************************************************************************************

DROP MATERIALIZED VIEW IF EXISTS sahm_ads.mv_ads_sa_data_cps_commission_di;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_sa_data_cps_commission_di
(
    init_date comment '数据日期'
    ,channel_id comment '渠道ID'
    ,channel_commission comment '佣金(美元)'
    ,create_time comment '数据加载时间'
) comment 'Data-AF广告依据渠道统计数据'
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
REFRESH ASYNC START('2025-02-20 10:25:00')  EVERY (interval 1 day)
PARTITION BY date_trunc('MONTH',`init_date`)
PROPERTIES (
    "auto_refresh_partitions_limit" = "2"
)
as
SELECT  t.init_date
     ,tt.channel_id
     ,round(coalesce(max(tt.channel_commission),0),9) as channel_commission
     ,now() as create_time
FROM sahm_ads.ads_sa_data_client_channel_detail_huoke_di t
         LEFT JOIN
(
    SELECT  coalesce(t1.init_date,t3.init_date)                                                                 AS init_date
         ,cast(coalesce(t1.channel_id,t3.channel_id)  as BIGINT)                                                AS channel_id
         ,(coalesce(t1.qualified_cnt,0)*coalesce(t2.settled_commission,0)+coalesce(t3.channel_commission,0))*0.27 AS channel_commission
    FROM
        (
            SELECT  date(qualified_time)      AS init_date
       ,channel_id
       ,COUNT(distinct member_id) AS qualified_cnt
        FROM sahm_ods.ods_hs_cps_merchant_member
    WHERE stage = 3 AND progress = 3 AND rule_type = 4 AND  qualified = 1 and status=1
      AND deleted = 0
    GROUP BY  date(qualified_time)
            ,channel_id
) t1
         LEFT JOIN
(
    SELECT  substr(period_date,1,7) AS period_month
         ,channel_id
         ,MAX(settled_commission_total)/max(settled_count) AS settled_commission
    FROM sahm_ods.ods_hs_cps_settlement_monthly
    WHERE deleted = 0
    GROUP BY  substr(period_date,1,7)
           ,channel_id
) t2
ON substr(t1.init_date, 1, 7) = t2.period_month AND t1.channel_id = t2.channel_id
         FULL JOIN
(
    SELECT  date(order_settled_date)  AS init_date
   ,channel_id
   ,SUM(channel_commission) AS channel_commission
    FROM sahm_ods.ods_hs_cps_member_trade_commission
WHERE deleted = 0
  AND order_status = 3
GROUP BY  date(order_settled_date)
        ,channel_id
    ) t3
ON t1.init_date = t3.init_date AND t1.channel_id = t3.channel_id
    ) tt
    ON t.init_date = tt.init_date
where tt.init_date is not null
GROUP BY  t.init_date
        ,tt.channel_id;
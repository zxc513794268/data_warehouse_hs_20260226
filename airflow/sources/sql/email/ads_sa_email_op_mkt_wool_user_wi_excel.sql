--@author:   junpeng.quan
--@time:     2024/7/29 14:26
--@version:  1.0.0
--@desc:     Sahm周运营数据,羊毛用户总数
--@modify:   

SELECT mc.stock_coupon_arrival_pnum AS `赠股到账用户数`
     , wu.wool_pnum                 AS `羊毛用户数`
     , wu.invited_wool_pnum         AS `被邀人羊毛数`
     , wu.inviter_wool_pnum         AS `邀请人羊毛数`
FROM (
         SELECT COUNT(DISTINCT member_id) AS stock_coupon_arrival_pnum
         FROM sahm_dwd.dwd_mkt_member_coupon_df
         WHERE SUBSTR(created_time, 1, 10) <= '{{ ds }}'
           AND status <> 0     -- 作废
           AND coupon_type = 3 -- 股票卡
           AND credited = 1 -- 到账
     ) mc
LEFT JOIN
(
    SELECT COUNT(1)                          AS wool_pnum
         , SUM(IF(invited_status = 1, 1, 0)) AS invited_wool_pnum
         , SUM(IF(inviter_status = 1, 1, 0)) AS inviter_wool_pnum
    FROM sahm_ads.ads_sa_email_op_mkt_wool_user_his_wi
    WHERE ds = '{{ ds }}'
) wu
ON 1 = 1
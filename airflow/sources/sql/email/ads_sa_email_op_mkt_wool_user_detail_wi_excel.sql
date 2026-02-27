--@author:   junpeng.quan
--@time:     2024/7/29 14:26
--@version:  1.0.0
--@desc:     Sahm周运营数据,羊毛用户总数
--@modify:   

SELECT member_id                           AS `羊毛用户uid`
     , COALESCE(invited_qualified_pnum, 0) AS `邀请入金达标情况`
     , COALESCE(inviter_member_id, '')     AS `该用户邀请人uid|渠道号`
     , COALESCE(reg_date, '')              AS `注册时间`
     , COALESCE(open_date, '')             AS `开户时间`
     , COALESCE(assets_in_date, '')        AS `入资时间`
     , COALESCE(qualified_time, '')        AS `入资达标时间`
     , COALESCE(first_arrival_time, '')    AS `首次赠股到账时间`
     , COALESCE(first_trade_date, '')      AS `首次卖出赠股时间`
FROM sahm_ads.ads_sa_email_op_mkt_wool_user_his_wi
WHERE ds = '{{ ds }}'
ORDER BY member_id
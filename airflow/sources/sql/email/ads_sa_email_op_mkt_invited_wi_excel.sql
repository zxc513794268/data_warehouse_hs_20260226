--@author:   junpeng.quan
--@time:     2024/7/29 14:13
--@version:  1.0.0
--@desc:     
--@modify:   

SELECT invite_num           AS `被邀注册人数`
     , open_cnt             AS `被邀开户人数`
     , assets_in_cnt        AS `被邀入资人数`
     , assets_valueable_cnt AS `被邀入资达标人数`
FROM sahm_ads.ads_sa_email_op_mkt_invited_wi
WHERE ds = '{{ ds }}'
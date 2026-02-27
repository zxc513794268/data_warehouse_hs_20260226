--@author:   junpeng.quan
--@time:     2024/7/29 14:16
--@version:  1.0.0
--@desc:     
--@modify:   

SELECT invite_num             AS `累计邀请人人数`
     , reg_cnt                AS `累计被邀注册人数`
     , open_cnt               AS `累计被邀开户人数`
     , assets_in_cnt          AS `累计被邀入资人数`
     , assets_valueable_cnt   AS `累计被邀入资达标人数`
     , assets_out_cnt         AS `累计被邀出金人数`
     , open_turn_ratio        AS `被邀注册-开户转化率`
     , asset_trun_ratio       AS `被邀开户-入资转化率`
     , asset_value_turn_ratio AS `被邀入资-入资达标转化率`
     , per_assets_in          AS `被邀请人-人均入资金额`
     , per_assets_out         AS `被邀请人-人均出金金额`
FROM sahm_ads.ads_sa_email_op_mkt_invited_his_wi
WHERE ds = '{{ ds }}'
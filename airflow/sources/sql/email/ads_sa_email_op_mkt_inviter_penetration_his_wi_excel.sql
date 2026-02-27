--@author:   junpeng.quan
--@time:     2024/7/29 13:41
--@version:  1.0.0
--@desc:     Sahm周运营报表-注册,开户,入资邀请人渗透率数据
--@modify:   

SELECT tag         AS `邀请节点类型`
     , invite_num  AS `邀请人数量`
     , reg_cnt     AS `注册受邀人数`
     , open_cnt    AS `开户受邀人数`
     , deposit_cnt AS `入资受邀人数`
FROM sahm_ads.ads_sa_email_op_mkt_inviter_penetration_his_wi
WHERE ds = '{{ ds }}'
ORDER BY tag
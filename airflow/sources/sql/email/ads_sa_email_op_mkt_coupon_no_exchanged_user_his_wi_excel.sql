--@author:   junpeng.quan
--@time:     2024/7/28 15:20
--@version:  1.0.0
--@desc:     Sahm周运营数据邮件自动播报, 需求链接:https://e5mgsch64p.feishu.cn/docx/Q2fadkac4oNWgKx2yZKcPgdbnkg
--           op - Operation(运营)
--           卡卷激活未兑换框架数据
--@modify:   

SELECT t1.member_id                  AS `member id`
     , t1.coupon_template_id         AS `卡卷id`
     , COALESCE(t2.deposit_date, '') AS `首入金日期`
     , COALESCE(t2.trade_date, '')   AS `首交易日期`
FROM (
         SELECT member_id
              , coupon_template_id
         FROM sahm_dwd.dwd_mkt_member_coupon_df
         WHERE SUBSTR(created_time, 1, 10) <= '{{ ds }}' -- 限制时间在周日之前
           AND coupon_template_id IN
               (53, 69, 108, 161, 175, 186, 54, 70, 109, 160, 176, 185, 110, 162, 50, 52, 57, 67, 84, 102, 106, 158,
                174, 187, 192, 193, 95, 98, 241)
           AND status = 1
           AND activated = 1
         GROUP BY member_id
                , coupon_template_id
     ) t1
LEFT JOIN sahm_dws.dws_sas_pub_user_first_data_df t2
ON t1.member_id = t2.member_id
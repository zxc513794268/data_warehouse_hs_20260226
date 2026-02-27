--@author:   junpeng.quan
--@time:     2024/7/28 14:23
--@version:  1.0.0
--@desc:     Sahm周运营数据邮件自动播报, 需求链接:https://e5mgsch64p.feishu.cn/docx/Q2fadkac4oNWgKx2yZKcPgdbnkg
--           op - Operation(运营)
--           卡卷数据框架数据
--@modify:


SELECT coupon_template_id                                      AS `卡卷id`
     , COUNT(1)                                                AS `发放张数`
     , SUM(IF(activated = 1, 1, 0))                            AS `激活数量`
     , SUM(IF(activated = 1 AND status = 3, 1, 0))             AS `已激活已兑换张数`
     , SUM(IF(activated = 1 AND status = 2, 1, 0))             AS `已激活兑换中张数`
     , SUM(IF(activated = 0 AND status = 1, 1, 0))             AS `未激活未兑换张数`
     , SUM(IF(activated = 1 AND status = 1, 1, 0))             AS `已激活未兑换张数`
     , SUM(IF(status = 4 AND activated_time < end_time, 1, 0)) AS `激活后失效张数`
     , SUM(IF(status = 4 AND activated_time IS NULL, 1, 0))    AS `激活前失效张数`
     , SUM(IF(activated = 1 AND status = 0, 1, 0))             AS `已激活作废张数`
     , SUM(IF(activated = 0 AND status = 0, 1, 0))             AS `未激活作废`
FROM sahm_dwd.dwd_mkt_member_coupon_df
WHERE SUBSTR(created_time, 1, 10) <= '{{ ds }}' -- 限制时间在周日之前
  AND coupon_template_id IN {{ var.value.op_markting_email_coupon_ids }}
GROUP BY coupon_template_id
order by coupon_template_id

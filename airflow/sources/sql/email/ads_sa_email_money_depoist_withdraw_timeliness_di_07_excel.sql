--@author:   lin.geng
--@time:     2025.11.01
--@version:  1.0.0
--@desc:     沙特出入金任务处理时效--表格7-出金申请条数日
--@modify:


-- 出金表 status [0待处理，1处理中，2已处理，3已撤销，4已驳回, 5:已提交,6:已废弃]
select
    '出金' as `类型`,
    '{{ ds }}' as `日期`,
    count(1) as `昨日申请数`,
    sum(CASE WHEN status in (2,3,4) then 1 else 0 end) as `昨日审核数`,
    round(case when count(1) > 0 then sum(CASE WHEN status in (2,3,4) then 1 else 0 end) / count(1) else 1 end, 4) * 100 as `当天审核率`,
    sum(CASE WHEN status in (0,1) and node_code = '400401' then 1 else 0 end) as `昨日待处理-初审数`,
    sum(CASE WHEN status in (0,1) and node_code = '400402' then 1 else 0 end) as `昨日待处理-二审数`,
    sum(CASE WHEN status = 2 then 1 else 0 end) as `昨日已完成数`,
    sum(CASE WHEN status = 3 then 1 else 0 end) as `昨日已撤销数`,
    sum(CASE WHEN status = 4 then 1 else 0 end) as `昨日已驳回数`--,
--sum(CASE WHEN status = 5 then 1 else 0 end) as `昨日已提交数`,
--sum(CASE WHEN status = 6 then 1 else 0 end) as `昨日已废弃数`
from sahm_ods.ods_hs_crm_money_member_money_withdraw
where to_date(created_date) = '{{ ds }}'
  and status not in (5,6)

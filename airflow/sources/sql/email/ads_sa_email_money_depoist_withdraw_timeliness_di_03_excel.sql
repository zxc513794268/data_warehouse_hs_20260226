--@author:   lin.geng
--@time:     2025.11.01
--@version:  1.0.0
--@desc:     沙特出入金任务处理时效--表格3-入金申请条数日
--@modify:

SELECT
    '入金' as `类型`,
    '{{ ds }}' as `日期`,
    if(t1.charge_type = 2, 'apple_pay', '子账户') as `入金类型`,
    count(1) as `昨日申请数`,
    sum(CASE WHEN t1.status in (1,2) then 1 else 0 end) as `昨日审核数`,
    round(case when count(1) > 0 then sum(CASE WHEN t1.status in (1,2) then 1 else 0 end) / count(1) else 1 end,4)*100 as `当天审核率`,
    sum(CASE WHEN t1.status = 0 and funds_direction = 0 then 1 else 0 end) as `昨日待处理数`,
    sum(CASE WHEN t1.status = 1 and funds_direction = 1 then 1 else 0 end) as `昨日入金中数`,
    sum(CASE WHEN t1.status = 1 and funds_direction = 2 then 1 else 0 end) as `昨日退款中数`,
    sum(CASE WHEN t1.status = 2 and funds_direction = 1 then 1 else 0 end) as `昨日已入金数`,
    sum(CASE WHEN t1.status = 2 and funds_direction = 2 then 1 else 0 end) as `昨日已退款数`
FROM sahm_ods.ods_hs_crm_money_broker_bank_arrival_record t1
where to_date(t1.created_date) = '{{ ds }}'
  and t1.funds_direction not in (3)
  and t1.charge_type not in (2)
group by if(t1.charge_type = 2, 'apple_pay', '子账户');

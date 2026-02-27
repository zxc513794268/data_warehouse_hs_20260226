--@author:   lin.geng
--@time:     2025.11.01
--@version:  1.0.0
--@desc:     沙特出入金任务处理时效--表格2-入金申请条数月
--@modify:

--`status` tinyint NOT NULL DEFAULT '0' COMMENT '[0:待处理;1:处理中;2:已到账;3:已退款;4:已驳回;5:已虚增未到账;6:入金失败;7:已驳回待退款]',
SELECT
    '入金' as `类型`,
    concat(substr('{{ next_ds }}',1,7),'-01',' ~ ','{{ next_ds }}') as `截至当前日期`,
    if(t1.charge_type = 2, 'apple_pay', '子账户') as `入金类型`,
    count(1) as `申请数`,
    sum(CASE WHEN t1.status = 0 and funds_direction = 0 then 1 else 0 end) as `待处理数`,
    sum(CASE WHEN t1.status = 1 and funds_direction = 1 then 1 else 0 end) as `入金中数`,
    sum(CASE WHEN t1.status = 1 and funds_direction = 2 then 1 else 0 end) as `退款中数`,
    sum(CASE WHEN t1.status = 2 and funds_direction = 1 then 1 else 0 end) as `已入金数`,
    sum(CASE WHEN t1.status = 2 and funds_direction = 2 then 1 else 0 end) as `已退款数`
FROM sahm_ods.ods_hs_crm_money_broker_bank_arrival_record t1
where to_date(t1.created_date) >= concat(substr('{{ next_ds }}',1,7),'-01')
  --and to_date(t1.created_date) <= '{{ next_ds }}'
  and t1.funds_direction not in (3)
  and t1.charge_type not in (2)
group by if(t1.charge_type = 2, 'apple_pay', '子账户')
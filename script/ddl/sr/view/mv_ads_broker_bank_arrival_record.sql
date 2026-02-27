DROP MATERIALIZED VIEW if exists sahm_ads.mv_ads_broker_bank_arrival_record;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_broker_bank_arrival_record
(
    `member_id`                      COMMENT  '用户ID'
    ,`first_failure_time`            COMMENT  '用户首次入金失败时间(根据匹配记录)'
    ,`is_deposit`                    COMMENT  '用户是否完成首次入金(根据匹配记录)'
    ,`sub_bank_account`              COMMENT  '银行账号(未解密)'
    ,`first_success_time`            COMMENT  '用户首次成功时间'
    ,`created_time`                  COMMENT  '刷新时间'
)
COMMENT "营销推送--用户IAM信息"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
REFRESH ASYNC EVERY (interval 1 minute) AS
select
sba.member_id as member_id
,bbar.first_failure_time as first_failure_time
,case when bbar.first_success_time is not null then 1 else 0 end as is_deposit
,bbar.sub_bank_account
,bbar.first_success_time
,now() as created_time
from
(
    select
            sub_bank_account
            ,min(case when matched_flag=2 and funds_direction in (0,1,2) then matched_date end) as first_failure_time
            ,min(case when matched_flag=1 and funds_direction=1 then matched_date end) as first_success_time
    from sahm_ods.ods_hs_crm_money_broker_bank_arrival_record
    group by sub_bank_account
) bbar
join
(
    select distinct member_id
    ,account_no
    from sahm_ods.ods_hs_crm_money_sub_bank_account
) sba
on sba.account_no=bbar.sub_bank_account
where  bbar.first_failure_time<coalesce(bbar.first_success_time,'9999-12-31')
order by member_id,first_failure_time,is_deposit;
CREATE VIEW IF NOT EXISTS sahm_ads.view_base_open_account_first_deposit_detail(
    reg_date                comment     '注册日期',
    member_id               comment     '用户ID',
    open_date               comment     '开户日期',
    deposit_date            comment     '入金日期',
    deposit_balance         comment     '入金金额',
    status                  comment     '用户状态',
    enter_process_date      comment     '进入开户流程日期',
    enter_page_date         comment     '进入开户首页日期',
    sponsor_deposit_date    comment     '发起入金日期',
    open_submit_date        comment     '提交开户申请日期'
)
AS
select
    a.reg_date as reg_date,
    a.member_id as member_id,
    a.open_date as open_date,
    a.deposit_date as deposit_date,
    a.deposit_balance as deposit_balance,
    a.status as status,
    b.occur_date as enter_process_date,
    c.occur_date as enter_page_date,
    d.occur_date as sponsor_deposit_date,
    e.occur_date as open_submit_date
from (
     select reg_date,
            member_id,
            open_date,
            deposit_date,
            deposit_balance,
            status
     from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
     where reg_date is not null
)a
left join (
    select member_id,
           occur_date
    from sahm_ads.ads_sa_data_open_account_deposit_detail_df
    where init_date = (select max(init_date) from sahm_ads.ads_sa_data_open_account_deposit_detail_df)
    and event_type = 4
)b on a.member_id = b.member_id
left join (
    select member_id,
           occur_date
    from sahm_ads.ads_sa_data_open_account_deposit_detail_df
    where init_date = (select max(init_date) from sahm_ads.ads_sa_data_open_account_deposit_detail_df)
    and event_type = 1
)c on a.member_id = c.member_id
left join (
    select member_id,
           occur_date
    from sahm_ads.ads_sa_data_open_account_deposit_detail_df
    where init_date = (select max(init_date) from sahm_ads.ads_sa_data_open_account_deposit_detail_df)
    and event_type = 3
)d on a.member_id = d.member_id
left join (
    select member_id,
           occur_date
    from sahm_ads.ads_sa_data_open_account_deposit_detail_df
    where init_date = (select max(init_date) from sahm_ads.ads_sa_data_open_account_deposit_detail_df)
    and event_type = 2
)e on a.member_id = e.member_id

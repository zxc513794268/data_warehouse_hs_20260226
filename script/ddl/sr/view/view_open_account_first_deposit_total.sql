CREATE VIEW IF NOT EXISTS sahm_ads.view_open_account_first_deposit_total(
    reg_date                    comment     '注册日期',
    reg_num                     comment     'APP注册未开户用户数',
    enter_process_num           comment     '进入开户流程用户数',
    open_submit_num             comment     '提交开户用户数',
    sponsor_deposit_num         comment     '入金发起用户数',
    open_success_num            comment     '开户审核通过用户数',
    enter_process_trans_rate    comment     '开户流程转化率',
    open_submit_trans_rate      comment     '提交开户转化率',
    open_success_pass_rate      comment     '开户审核通过率',
    open_success_trans_rate     comment     '开户审核转化率',
    sponsor_deposit_trans_rate  comment     '入金发起率',
    deposit_success_num         comment     '入金成功人数',
    deposit_success_trans_rate  comment     '入金成功转化率'
)
AS
select
    reg_date,
    case
        when reg_num is null then 0
        else reg_num
    end as reg_num,
    case
        when enter_process_num is null then 0
        else enter_process_num
    end as enter_process_num,
    case
        when open_submit_num is null then 0
        else open_submit_num
    end as open_submit_num,
    case
        when sponsor_deposit_num is null then 0
        else sponsor_deposit_num
    end as sponsor_deposit_num,
    case
        when open_success_num is null then 0
        else open_success_num
    end as open_success_num,
    case
        when enter_process_num is null then 0.0000
        when reg_num is null then 0.0000
        else ROUND(if(reg_num != 0,enter_process_num/reg_num,0),4)
    end as enter_process_trans_rate,
    case
        when open_submit_num is null then 0.0000
        when enter_process_num is null then 0.0000
        else ROUND(if(enter_process_num != 0,open_submit_num/enter_process_num,0),4)
    end as open_submit_trans_rate,
    case
        when open_success_num is null then 0.0000
        when open_submit_num is null then 0.0000
        else ROUND(if(open_submit_num != 0,open_success_num/open_submit_num,0),4)
    end as open_success_pass_rate,
    case
        when open_success_num is null then 0.0000
        when enter_page_num is null then 0.0000
        else ROUND(if(enter_page_num != 0,open_success_num/enter_page_num,0),4)
    end as open_success_trans_rate,
    case
        when sponsor_deposit_num is null then 0.0000
        when open_success_num is null then 0.0000
        else ROUND(if(open_success_num != 0,sponsor_deposit_num/open_success_num,0),4)
    end as sponsor_deposit_trans_rate,
    case
        when deposit_success_num is null then 0
        else deposit_success_num
    end as deposit_success_num,
    case
        when deposit_success_num is null then 0.0000
        when reg_num is null then 0.0000
        else ROUND(if(reg_num != 0,deposit_success_num/reg_num,0),4)
    end as deposit_success_trans_rate
from sahm_ads.view_base_open_account_first_deposit_total
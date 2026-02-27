CREATE VIEW IF NOT EXISTS sahm_ads.view_base_first_deposit_trans_rate(
    reg_date comment '注册日期',
    reg_num comment '注册人数',
    first_deposit_num_day_01 comment '当日入金人数',
    first_deposit_num_day_02 comment '第1日入金人数',
    first_deposit_num_day_03 comment '第2日入金人数',
    first_deposit_num_day_04 comment '第3日入金人数',
    first_deposit_num_day_05 comment '第4日入金人数',
    first_deposit_num_day_06 comment '第5日入金人数',
    first_deposit_num_day_07 comment '第6日入金人数',
    first_deposit_num_day_08 comment '第7日入金人数',
    first_deposit_num_day_09 comment '第8日入金人数',
    first_deposit_num_day_10 comment '第9日入金人数',
    first_deposit_num_day_11 comment '第10日入金人数',
    first_deposit_num_day_12 comment '第11日入金人数',
    first_deposit_num_day_13 comment '第12日入金人数',
    first_deposit_num_day_14 comment '第13日入金人数',
    first_deposit_num_day_15 comment '第14日入金人数',
    first_deposit_num_day_16 comment '第15日入金人数',
    first_deposit_num_day_17 comment '第16日入金人数',
    first_deposit_num_day_18 comment '第17日入金人数',
    first_deposit_num_day_19 comment '第18日入金人数',
    first_deposit_num_day_20 comment '第19日入金人数',
    first_deposit_num_day_21 comment '第20日入金人数',
    first_deposit_num_day_22 comment '第21日入金人数',
    first_deposit_num_day_23 comment '第22日入金人数',
    first_deposit_num_day_24 comment '第23日入金人数',
    first_deposit_num_day_25 comment '第24日入金人数',
    first_deposit_num_day_26 comment '第25日入金人数',
    first_deposit_num_day_27 comment '第26日入金人数',
    first_deposit_num_day_28 comment '第27日入金人数',
    first_deposit_num_day_29 comment '第28日入金人数',
    first_deposit_num_day_30 comment '第29日入金人数',
    first_deposit_num_day_31 comment '第30日入金人数'
)
AS
select
tmp_01.reg_date as reg_date,
tmp_01.reg_num as reg_num,
case
    when tmp_02.first_deposit_num_day_01 is null then 0
    else tmp_02.first_deposit_num_day_01
end as first_deposit_num_day_01,
case
    when tmp_03.first_deposit_num_day_02 is null then 0
    else tmp_03.first_deposit_num_day_02
end as first_deposit_num_day_02,
case
    when tmp_04.first_deposit_num_day_03 is null then 0
    else tmp_04.first_deposit_num_day_03
end as first_deposit_num_day_03,
case
    when tmp_05.first_deposit_num_day_04 is null then 0
    else tmp_05.first_deposit_num_day_04
end as first_deposit_num_day_04,
case
    when tmp_06.first_deposit_num_day_05 is null then 0
    else tmp_06.first_deposit_num_day_05
end as first_deposit_num_day_05,
case
    when tmp_07.first_deposit_num_day_06 is null then 0
    else tmp_07.first_deposit_num_day_06
end as first_deposit_num_day_06,
case
    when tmp_08.first_deposit_num_day_07 is null then 0
    else tmp_08.first_deposit_num_day_07
end as first_deposit_num_day_07,
case
    when tmp_09.first_deposit_num_day_08 is null then 0
    else tmp_09.first_deposit_num_day_08
end as first_deposit_num_day_08,
case
    when tmp_10.first_deposit_num_day_09 is null then 0
    else tmp_10.first_deposit_num_day_09
end as first_deposit_num_day_09,
case
    when tmp_11.first_deposit_num_day_10 is null then 0
    else tmp_11.first_deposit_num_day_10
end as first_deposit_num_day_10,
case
    when tmp_12.first_deposit_num_day_11 is null then 0
    else tmp_12.first_deposit_num_day_11
end as first_deposit_num_day_11,
case
    when tmp_13.first_deposit_num_day_12 is null then 0
    else tmp_13.first_deposit_num_day_12
end as first_deposit_num_day_12,
case
    when tmp_14.first_deposit_num_day_13 is null then 0
    else tmp_14.first_deposit_num_day_13
end as first_deposit_num_day_13,
case
    when tmp_15.first_deposit_num_day_14 is null then 0
    else tmp_15.first_deposit_num_day_14
end as first_deposit_num_day_14,
case
    when tmp_16.first_deposit_num_day_15 is null then 0
    else tmp_16.first_deposit_num_day_15
end as first_deposit_num_day_15,
case
    when tmp_17.first_deposit_num_day_16 is null then 0
    else tmp_17.first_deposit_num_day_16
end as first_deposit_num_day_16,
case
    when tmp_18.first_deposit_num_day_17 is null then 0
    else tmp_18.first_deposit_num_day_17
end as first_deposit_num_day_17,
case
    when tmp_19.first_deposit_num_day_18 is null then 0
    else tmp_19.first_deposit_num_day_18
end as first_deposit_num_day_18,
case
    when tmp_20.first_deposit_num_day_19 is null then 0
    else tmp_20.first_deposit_num_day_19
end as first_deposit_num_day_19,
case
    when tmp_21.first_deposit_num_day_20 is null then 0
    else tmp_21.first_deposit_num_day_20
end as first_deposit_num_day_20,
case
    when tmp_22.first_deposit_num_day_21 is null then 0
    else tmp_22.first_deposit_num_day_21
end as first_deposit_num_day_21,
case
    when tmp_23.first_deposit_num_day_22 is null then 0
    else tmp_23.first_deposit_num_day_22
end as first_deposit_num_day_22,
case
    when tmp_24.first_deposit_num_day_23 is null then 0
    else tmp_24.first_deposit_num_day_23
end as first_deposit_num_day_23,
case
    when tmp_25.first_deposit_num_day_24 is null then 0
    else tmp_25.first_deposit_num_day_24
end as first_deposit_num_day_24,
case
    when tmp_26.first_deposit_num_day_25 is null then 0
    else tmp_26.first_deposit_num_day_25
end as first_deposit_num_day_25,
case
    when tmp_27.first_deposit_num_day_26 is null then 0
    else tmp_27.first_deposit_num_day_26
end as first_deposit_num_day_26,
case
    when tmp_28.first_deposit_num_day_27 is null then 0
    else tmp_28.first_deposit_num_day_27
end as first_deposit_num_day_27,
case
    when tmp_29.first_deposit_num_day_28 is null then 0
    else tmp_29.first_deposit_num_day_28
end as first_deposit_num_day_28,
case
    when tmp_30.first_deposit_num_day_29 is null then 0
    else tmp_30.first_deposit_num_day_29
end as first_deposit_num_day_29,
case
    when tmp_31.first_deposit_num_day_30 is null then 0
    else tmp_31.first_deposit_num_day_30
end as first_deposit_num_day_30,
case
    when tmp_32.first_deposit_num_day_31 is null then 0
    else tmp_32.first_deposit_num_day_31
end as first_deposit_num_day_31
from
(select
reg_date,
count(distinct member_id) as reg_num
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where reg_date is not null
group by reg_date
) tmp_01
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_01
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = reg_date
group by reg_date
) tmp_02 on tmp_01.reg_date = tmp_02.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_02
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,1)
group by reg_date
) tmp_03 on tmp_01.reg_date = tmp_03.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_03
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,2)
group by reg_date
) tmp_04 on tmp_01.reg_date = tmp_04.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_04
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,3)
group by reg_date
) tmp_05 on tmp_01.reg_date = tmp_05.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_05
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,4)
group by reg_date
) tmp_06 on tmp_01.reg_date = tmp_06.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_06
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,5)
group by reg_date
) tmp_07 on tmp_01.reg_date = tmp_07.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_07
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,6)
group by reg_date
) tmp_08 on tmp_01.reg_date = tmp_08.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_08
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,7)
group by reg_date
) tmp_09 on tmp_01.reg_date = tmp_09.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_09
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,8)
group by reg_date
) tmp_10 on tmp_01.reg_date = tmp_10.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_10
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,9)
group by reg_date
) tmp_11 on tmp_01.reg_date = tmp_11.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_11
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,10)
group by reg_date
) tmp_12 on tmp_01.reg_date = tmp_12.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_12
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,11)
group by reg_date
) tmp_13 on tmp_01.reg_date = tmp_13.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_13
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,12)
group by reg_date
) tmp_14 on tmp_01.reg_date = tmp_14.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_14
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,13)
group by reg_date
) tmp_15 on tmp_01.reg_date = tmp_15.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_15
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,14)
group by reg_date
) tmp_16 on tmp_01.reg_date = tmp_16.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_16
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,15)
group by reg_date
) tmp_17 on tmp_01.reg_date = tmp_17.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_17
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,16)
group by reg_date
) tmp_18 on tmp_01.reg_date = tmp_18.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_18
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,17)
group by reg_date
) tmp_19 on tmp_01.reg_date = tmp_19.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_19
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,18)
group by reg_date
) tmp_20 on tmp_01.reg_date = tmp_20.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_20
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,19)
group by reg_date
) tmp_21 on tmp_01.reg_date = tmp_21.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_21
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,20)
group by reg_date
) tmp_22 on tmp_01.reg_date = tmp_22.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_22
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,21)
group by reg_date
) tmp_23 on tmp_01.reg_date = tmp_23.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_23
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,22)
group by reg_date
) tmp_24 on tmp_01.reg_date = tmp_24.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_24
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,23)
group by reg_date
) tmp_25 on tmp_01.reg_date = tmp_25.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_25
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,24)
group by reg_date
) tmp_26 on tmp_01.reg_date = tmp_26.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_26
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,25)
group by reg_date
) tmp_27 on tmp_01.reg_date = tmp_27.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_27
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,26)
group by reg_date
) tmp_28 on tmp_01.reg_date = tmp_28.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_28
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,27)
group by reg_date
) tmp_29 on tmp_01.reg_date = tmp_29.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_29
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,28)
group by reg_date
) tmp_30 on tmp_01.reg_date = tmp_30.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_30
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,29)
group by reg_date
) tmp_31 on tmp_01.reg_date = tmp_31.reg_date
left join
(select
reg_date,
count(distinct member_id) as first_deposit_num_day_31
from sahm_ads.ads_sa_data_first_open_account_deposit_success_data_df
where deposit_date is not null
and deposit_balance is not null
and deposit_balance != 0
and deposit_date = date_add(reg_date,30)
group by reg_date
) tmp_32 on tmp_01.reg_date = tmp_32.reg_date

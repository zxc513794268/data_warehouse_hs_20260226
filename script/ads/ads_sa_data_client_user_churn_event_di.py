#!/usr/bin/python
# -*- coding: utf-8 -*-
## **************************************************************************
# ** Program Name          : ads_sa_data_client_user_churn_event_di.py
# ** Program Version       : V1.0.0
# ** Function Description  : ads层开发脚本
# ** Business Description  : 沙特只卖出赠股和沉默流失行为事件
# ** Parameter Description : 沙特只卖出赠股和沉默流失行为事件
# ** Execution Frequency   : day
# ** Author                : @richard.liu
# ** Create Date           : 2025-11-20
# ** Data Source           :
# ** Log                   :
## **************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_client_user_churn_event_di").enableHiveSupport().getOrCreate()
    ####====================================================================== Parameter ===================================================================================================####
    # User-defined  variable
    start_date = sys.argv[1]
    end_date = str(sys.argv[2]) if len(sys.argv) > 2 else start_date


    print("跑数区间 FROM" + f"start_date:{start_date}" + f"  To endDate:{end_date}")
    ####=========================================================================SQL======================================================================================================####

    ads_sa_data_client_user_churn_event_execution_date = f"""
    select date_add('{start_date}', i) as execution_date
    from (
        select explode(sequence(0, datediff('{end_date}', '{start_date}'))) as i
    ) a
    """

    ads_sa_data_client_user_churn_event_user_profile_asset = f"""
    select member_id
        ,current_net_balance
        ,ds
    from sahm_ads.ads_sa_user_profile_asset_attribute_di
    where ds in (select execution_date from ads_sa_data_client_user_churn_event_execution_date)
    """

    ads_sa_data_client_user_churn_event_asset_in_out = f"""
    select  member_id
        ,business_type
        ,actual_balance
        ,occur_time
        ,money_type
        ,ds
    from sahm_dws.dws_sas_trd_client_asset_jour_inf_di
    where ds='{end_date}'
    """

    ads_sa_data_client_user_churn_event_trade_data = f"""
    select member_id
        ,stock_code
        ,entrust_bs
        ,money_type
        ,exchange_type
        ,entrust_cnt
        ,fare0
        ,trade_date
        ,balance_log_date
        ,flag_bit
        ,security_type
        ,ds
    from sahm_dws.dws_sas_trd_client_trade_success_detail_di
    where status in (1,5)
    """


    ads_sa_data_client_user_churn_event_trade_entrust_data = f"""
    select market
        ,transact_time
        ,member_id
        ,stock_type
        ,flag_bit
        ,status
        ,trade_date
        ,ds
from sahm_dws.dws_sas_trd_client_success_entrust_di
where status in (1,5)
    """


    ads_sa_data_client_user_churn_event_asset_in_out_stat = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
)
select b2.execution_date
     , b1.member_id
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd')=b2.execution_date and b1.business_type in (1, 3), b1.actual_balance * b1.rate, 0))            as assets_in_balance_sar_current_day
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd')=b2.execution_date and b1.business_type in (1, 3), 1, 0))                                      as assets_in_times_current_day
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd')=b2.execution_date and b1.business_type in (2, 4), b1.actual_balance * b1.rate, 0))            as assets_out_balance_sar_current_day
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd')=b2.execution_date and b1.business_type in (2, 4), 1, 0))                                      as assets_out_times_current_day

     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between date_sub(b2.execution_date, dayofweek(b2.execution_date) - 1) and b2.execution_date and b1.business_type in (1, 3), b1.actual_balance * b1.rate, 0))            as assets_in_balance_sar_current_week
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between date_sub(b2.execution_date, dayofweek(b2.execution_date) - 1) and b2.execution_date and b1.business_type in (1, 3), 1, 0))                                      as assets_in_times_current_week
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between date_sub(b2.execution_date, dayofweek(b2.execution_date) - 1) and b2.execution_date and b1.business_type in (2, 4), b1.actual_balance * b1.rate, 0))            as assets_out_balance_sar_current_week
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between date_sub(b2.execution_date, dayofweek(b2.execution_date) - 1) and b2.execution_date and b1.business_type in (2, 4), 1, 0))                                      as assets_out_times_current_week

     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between trunc(b2.execution_date, 'mm') and b2.execution_date and b1.business_type in (1, 3), b1.actual_balance * b1.rate, 0))          as assets_in_balance_sar_current_month
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between trunc(b2.execution_date, 'mm') and b2.execution_date and b1.business_type in (1, 3), 1, 0))                                    as assets_in_times_current_month
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between trunc(b2.execution_date, 'mm') and b2.execution_date and b1.business_type in (2, 4), b1.actual_balance * b1.rate, 0))          as assets_out_balance_sar_current_month
     , sum(if(date_format(b1.occur_time, 'yyyy-MM-dd') between trunc(b2.execution_date, 'mm') and b2.execution_date and b1.business_type in (2, 4), 1, 0))                                    as assets_out_times_current_month

     , max(if(date_format(b1.occur_time, 'yyyy-MM-dd')<=b2.execution_date and b1.business_type in (1, 3), date_format(b1.occur_time, 'yyyy-MM-dd'), null)) as last_assets_in_date
     , max(if(date_format(b1.occur_time, 'yyyy-MM-dd')<=b2.execution_date and b1.business_type in (2, 4), date_format(b1.occur_time, 'yyyy-MM-dd'), null)) as last_assets_out_date
     , max(if(date_format(b1.occur_time, 'yyyy-MM-dd')<=b2.execution_date and b1.business_type in (2, 4), date_format(b1.occur_time, 'yyyy-MM-dd HH:mm:ss'), null)) as last_assets_out_time
from (
         select a1.member_id
              , a1.business_type
              , a1.actual_balance
              , if(a1.money_type = 'SAR', 1, a2.rate) as rate
              , a1.occur_time
         from ads_sa_data_client_user_churn_event_asset_in_out a1
         left join (
            select balance_log_date
                    ,origin_currency
                    ,rate
            from sahm_dim.dim_sa_pub_settle_exchange_rate_df
            where exchange_rate_type = 2
              and dest_currency = 'SAR'
              and calculate_method = 0
              and data_status = 1
            group by balance_log_date
                   ,origin_currency
                   ,rate
         ) a2
         on date_format(a1.occur_time, 'yyyy-MM-dd') = a2.balance_log_date
         and a1.money_type = a2.origin_currency
         where a1.business_type in (1, 2, 3, 4)
     )b1
cross join execution_date_table b2
group by b2.execution_date
       , b1.member_id
    """


    ads_sa_data_client_user_churn_event_last_assets_out_assets_in_times = f"""
    with last_assets_out_time_table as (
    select member_id
            ,execution_date
            ,last_assets_out_time
    from ads_sa_data_client_user_churn_event_asset_in_out_stat
)
select a1.member_id
        ,a2.execution_date
        ,sum(if(date_format(a1.occur_time,'yyyy-MM-dd HH:mm:ss')>a2.last_assets_out_time and  date_format(a1.occur_time,'yyyy-MM-dd')<=a2.execution_date,1 ,0)) as last_assets_out_assets_in_times
from ads_sa_data_client_user_churn_event_asset_in_out a1
join last_assets_out_time_table a2
on a1.member_id=a2.member_id
where a1.business_type in (1,3)
group by a1.member_id,a2.execution_date
    """

    ads_sa_data_client_user_churn_event_trade_commission = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
),daily_commission_income_table as (
    select a1.trade_date
           ,a1.member_id
           ,sum(if(a1.money_type = 'SAR' ,a1.fare0,a1.fare0*a2.rate)) as daily_commission_income
    from ads_sa_data_client_user_churn_event_trade_data a1
    left join (
        select  balance_log_date
                ,origin_currency
                ,cast(max(if(calculate_method = 1,1/rate,rate)) as decimal(32,9)) as rate
            from sahm_dim.dim_sa_pub_settle_exchange_rate_df
            where exchange_rate_type = 2
            and dest_money_type = 32
            group by  balance_log_date,origin_currency
        )a2
    on  a1.ds=a2.balance_log_date and a1.money_type=a2.origin_currency
    group by a1.trade_date,a1.member_id
)
select a2.execution_date
        ,a1.member_id
        ,sum(if(a1.trade_date<=a2.execution_date,a1.daily_commission_income,0)) as his_traded_commission
from daily_commission_income_table a1
cross join execution_date_table a2
group by a2.execution_date,a1.member_id
    """

    ads_sa_data_client_user_churn_event_trade_stat_daily = f"""
    select a1.member_id
        ,a1.trade_date as trade_date
        ,a1.exchange_type
        ,sum(entrust_cnt) as entrust_cnt_sum
from ads_sa_data_client_user_churn_event_trade_data a1
where  (a1.security_type <> 8192 or (a1.security_type = 8192 and a1.flag_bit & (2 + 4 + 8) = 0))
group by a1.member_id,a1.trade_date,a1.exchange_type
    """


    ads_sa_data_client_user_churn_event_trade_stat = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
),total_trade_count_table as (
    select a1.member_id
            ,a2.execution_date
            ,sum(if(a1.trade_date<=a2.execution_date,a1.entrust_cnt_sum,0)) as total_trade_count
            ,sum(if(a1.trade_date<=a2.execution_date and a1.exchange_type = 'P',a1.entrust_cnt_sum,0)) as total_trade_count_us
            ,sum(if(a1.trade_date<=a2.execution_date and a1.exchange_type = 'SA',a1.entrust_cnt_sum,0)) as total_trade_count_sa
    from ads_sa_data_client_user_churn_event_trade_stat_daily  a1
    cross join execution_date_table a2
    group by a1.member_id,a2.execution_date
)
select b1.member_id
        ,b1.execution_date
        ,date_format(b1.last_trade_time,'yyyy-MM-dd') as last_trade_date
        ,date_format(b1.last_trade_time_us,'yyyy-MM-dd') as last_trade_date_us
        ,date_format(b1.last_trade_time_sa,'yyyy-MM-dd') as last_trade_date_sa
        ,b2.total_trade_count
        ,b2.total_trade_count_us
        ,b2.total_trade_count_sa
        ,b1.first_trade_time
        ,b1.first_trade_time_us
        ,b1.first_trade_time_sa
        ,b1.last_trade_time
        ,b1.last_trade_time_us
        ,b1.last_trade_time_sa
        ,case
            when coalesce(b2.total_trade_count,0)<2 then -1
            else ROUND((unix_timestamp(coalesce(b1.last_trade_time,''))-unix_timestamp(coalesce(b1.first_trade_time,'')))/(coalesce(b2.total_trade_count,0)*86400.0),2)
        end as avg_trading_days_interval
       ,case
            when coalesce(b2.total_trade_count_us,0)<2 then -1
            else ROUND((unix_timestamp(coalesce(b1.last_trade_time_us,''))-unix_timestamp(coalesce(b1.first_trade_time_us,'')))/(coalesce(b2.total_trade_count_us,0)*86400.0),2)
        end as avg_trading_days_interval_us
        ,case
            when coalesce(b2.total_trade_count_sa,0)<2 then -1
            else ROUND((unix_timestamp(coalesce(b1.last_trade_time_sa,''))-unix_timestamp(coalesce(b1.first_trade_time_sa,'')))/(coalesce(b2.total_trade_count_sa,0)*86400.0),2)
        end as avg_trading_days_interval_sa
from (
    select a1.member_id
            ,a2.execution_date
            ,date_format(max(if(a1.trade_date<=a2.execution_date,a1.transact_time,null)),'yyyy-MM-dd HH:mm:ss')                                          AS last_trade_time
            ,date_format(max(if(a1.trade_date<=a2.execution_date and a1.market = 2,a1.transact_time,null)),'yyyy-MM-dd HH:mm:ss')                        AS last_trade_time_us
            ,date_format(max(if(a1.trade_date<=a2.execution_date and a1.market = 8,a1.transact_time,null)),'yyyy-MM-dd HH:mm:ss')                        AS last_trade_time_sa

            ,date_format(min(a1.transact_time),'yyyy-MM-dd HH:mm:ss')  as first_trade_time
            ,date_format(min(if(a1.market = 2,a1.transact_time,null)),'yyyy-MM-dd HH:mm:ss')  as first_trade_time_us
            ,date_format(min(if(a1.market = 8,a1.transact_time,null)),'yyyy-MM-dd HH:mm:ss')  as first_trade_time_sa
    from ads_sa_data_client_user_churn_event_trade_entrust_data a1
    cross join execution_date_table a2
    where  (a1.stock_type <> 8192 or (a1.stock_type = 8192 and a1.flag_bit & (2 + 4 + 8) = 0))
    and a1.status in (1,5)
    group by a1.member_id,a2.execution_date
)b1
join total_trade_count_table b2
on b1.member_id=b2.member_id and b1.execution_date=b2.execution_date
    """


    ads_sa_data_client_user_churn_event_last_assets_out_trade_count = f"""
    with last_assets_out_date_table as (
    select member_id
            ,execution_date
            ,last_assets_out_date
    from ads_sa_data_client_user_churn_event_asset_in_out_stat
)
select a1.member_id
        ,a2.execution_date
        ,sum(a1.entrust_cnt_sum) as last_assets_out_trade_count
from ads_sa_data_client_user_churn_event_trade_stat_daily a1
join last_assets_out_date_table a2
on a1.member_id=a2.member_id and a1.trade_date>a2.last_assets_out_date and a1.trade_date<=a2.execution_date
group by a1.member_id,a2.execution_date
    """


    ads_sa_data_client_user_churn_event_sell_giftedstock = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
),daily_sell_giftedstock_count_table as (
    select a1.member_id
            ,a1.trade_date
            ,sum(a1.entrust_cnt)                                                            as total_trade_count
            ,sum(if(a1.entrust_bs=2 and a2.member_id is not null,a1.entrust_cnt,0))         as sell_giftedstock_count
            ,max(if(a1.entrust_bs=2 and a2.member_id is not null,a1.trade_date,null))       as last_sell_giftedstock_date
    from ads_sa_data_client_user_churn_event_trade_data a1
    left join (
        select distinct member_id
                    ,exchange_type
                    ,cast(get_json_object(features, '$.stockCode') as string) as stock_code
        from sahm_dwd.dwd_sa_mkt_coupon_exchange_record_df
        where coupon_type=3 --3是赠股
        and status=2
    ) a2
    on a1.member_id=a2.member_id and a1.stock_code=a2.stock_code and a1.exchange_type=a2.exchange_type
    where (a1.security_type <> 8192 or (a1.security_type = 8192 and a1.flag_bit & (2 + 4 + 8) = 0))
    group by a1.member_id,a1.trade_date
)
select a1.member_id
        ,a2.execution_date
        ,sum(if(a1.trade_date<=a2.execution_date,a1.sell_giftedstock_count,0))          as his_sell_giftedstock_count
        ,max(if(a1.trade_date<=a2.execution_date,a1.last_sell_giftedstock_date,null))   as last_sell_giftedstock_date
        ,sum(if(a1.trade_date<=a2.execution_date,a1.total_trade_count,0))               as his_trade_count
from daily_sell_giftedstock_count_table a1
cross join execution_date_table a2
group by a1.member_id,a2.execution_date
    """


    ads_sa_data_client_user_churn_event_is_onlysell_giftedstock = f"""
    select a1.member_id
        ,a1.execution_date
        ,a1.his_sell_giftedstock_count as sell_giftedstock_count
        ,a3.last_assets_in_date -- 最后一次入资日期
        ,a1.last_sell_giftedstock_date
        ,1 as is_onlysell_giftedstock
from ads_sa_data_client_user_churn_event_sell_giftedstock a1
join ads_sa_data_client_user_churn_event_user_profile_asset a2
on a1.member_id=a2.member_id and a1.execution_date=a2.ds
left join ads_sa_data_client_user_churn_event_asset_in_out_stat a3
on a1.member_id=a3.member_id and a1.execution_date=a3.execution_date
left join ads_sa_data_client_user_churn_event_trade_stat a4
on a1.member_id=a4.member_id and a1.execution_date=a4.execution_date
where a1.his_sell_giftedstock_count=a1.his_trade_count
and a2.current_net_balance<10
and (a3.last_assets_in_date<=a1.last_sell_giftedstock_date or a3.last_assets_in_date is null)
and a1.his_trade_count>0
    """


    ads_sa_data_client_user_churn_event_is_day_churn = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
)
select b1.member_id
        ,b1.execution_date
       ,'1' as is_day_churn
from (
    select a1.member_id
            ,a2.execution_date
    from ads_sa_data_client_user_churn_event_asset_in_out a1 --每天全量
    cross join execution_date_table a2
    where a1.business_type in (2,4)  --出资
    and date_format(a1.occur_time,'yyyy-MM-dd')=a2.execution_date
    group by a1.member_id,a2.execution_date
) b1
join ads_sa_data_client_user_churn_event_user_profile_asset b2
on b1.member_id=b2.member_id and b1.execution_date=b2.ds
where b2.current_net_balance<10
    """


    ads_sa_data_client_user_churn_event_is_week_churn = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
)
select b1.member_id
        ,b1.execution_date
       ,'1' as is_week_churn
from (
    select a1.member_id
            ,a2.execution_date
    from ads_sa_data_client_user_churn_event_asset_in_out a1 --每天全量
    cross join execution_date_table a2
    where a1.business_type in (2,4)  --出资
    and date_format(a1.occur_time,'yyyy-MM-dd') between date_sub(a2.execution_date, dayofweek(a2.execution_date) - 1) and a2.execution_date
    group by a1.member_id,a2.execution_date
) b1
join ads_sa_data_client_user_churn_event_user_profile_asset b2
on b1.member_id=b2.member_id and b1.execution_date=b2.ds
where b2.current_net_balance<10
    """


    ads_sa_data_client_user_churn_event_is_month_churn = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
)
select b1.member_id
        ,b1.execution_date
       ,'1' as is_month_churn
from (
    select a1.member_id
            ,a2.execution_date
    from ads_sa_data_client_user_churn_event_asset_in_out a1 --每天全量
    cross join execution_date_table a2
    where a1.business_type in (2,4)  --出资
    and date_format(a1.occur_time,'yyyy-MM-dd') between trunc(a2.execution_date, 'mm') and a2.execution_date
    group by a1.member_id,a2.execution_date
) b1
join ads_sa_data_client_user_churn_event_user_profile_asset b2
on b1.member_id=b2.member_id and b1.execution_date=b2.ds
where b2.current_net_balance<10
    """



    ads_sa_data_client_user_churn_event_is_trade_inactive = f"""
    select a1.ds as execution_date
        ,a1.member_id
        ,case
            when datediff(a1.ds,a3.last_trade_date)>=30 and a3.total_trade_count<=2 then 1
            when datediff(a1.ds,a3.last_trade_date)>=60 and a3.avg_trading_days_interval<1 then 1
            else 0
        end as is_all_trade_inactive
        ,case
            when datediff(a1.ds,a3.last_trade_date_us)>=30 and a3.total_trade_count_us<=2 then 1
            when datediff(a1.ds,a3.last_trade_date_us)>=60 and a3.avg_trading_days_interval_us<1 then 1
            else 0
        end as is_us_trade_inactive
        ,case
            when datediff(a1.ds,a3.last_trade_date_sa)>=30 and a3.total_trade_count_sa<=2 then 1
            when datediff(a1.ds,a3.last_trade_date_sa)>=60 and a3.avg_trading_days_interval_sa<1 then 1
            else 0
        end as is_sa_trade_inactive
from ads_sa_data_client_user_churn_event_user_profile_asset a1
left join ads_sa_data_client_user_churn_event_asset_in_out_stat a2
on a1.member_id=a2.member_id  and a1.ds=a2.execution_date
left join ads_sa_data_client_user_churn_event_trade_stat a3
on a1.member_id=a3.member_id  and a1.ds=a3.execution_date
where a1.current_net_balance>50
and datediff(a1.ds,a2.last_assets_in_date)>=30
    """



    ads_sa_data_client_user_churn_event_is_trade_churn = f"""
    select a1.ds as execution_date
        ,a1.member_id
        ,if(datediff(a1.ds,a3.last_trade_date)>=30,1,0) as is_all_trade_churn
        ,if(datediff(a1.ds,a3.last_trade_date_us)>=30,1,0) as is_us_trade_churn
        ,if(datediff(a1.ds,a3.last_trade_date_sa)>=30,1,0) as is_sa_trade_churn
from ads_sa_data_client_user_churn_event_user_profile_asset a1
left join ads_sa_data_client_user_churn_event_asset_in_out_stat a2
on a1.member_id=a2.member_id  and a1.ds=a2.execution_date
left join ads_sa_data_client_user_churn_event_trade_stat a3
on a1.member_id=a3.member_id  and a1.ds=a3.execution_date
where a1.current_net_balance<=50
and datediff(a1.ds,a2.last_assets_in_date)>=15
    """


    ads_sa_data_client_user_churn_event_result = f"""
    with execution_date_table as (
    select execution_date
    from ads_sa_data_client_user_churn_event_execution_date
)
select a1.member_id
        ,coalesce(a3.sell_giftedstock_count,0) as sell_giftedstock_count
        ,a10.last_assets_in_date
        ,a9.last_trade_date
        ,a13.his_traded_commission

        ,coalesce(a3.is_onlysell_giftedstock,0) as is_onlysell_giftedstock
        ,coalesce(a4.is_day_churn,0) as is_day_churn
        ,coalesce(a5.is_week_churn,0) as is_week_churn
        ,coalesce(a6.is_month_churn,0) as is_month_churn
        ,coalesce(a11.is_us_trade_inactive,0) as is_us_trade_inactive
        ,coalesce(a11.is_sa_trade_inactive,0) as is_sa_trade_inactive
        ,coalesce(a11.is_all_trade_inactive,0) as is_all_trade_inactive
        ,coalesce(a12.is_us_trade_churn,0) as is_us_trade_churn
        ,coalesce(a12.is_sa_trade_churn,0) as is_sa_trade_churn
        ,coalesce(a12.is_all_trade_churn,0) as is_all_trade_churn


        ,cast(null as int) as is_first_time_day_churn
        ,cast(null as int) as is_first_time_week_churn
        ,cast(null as int) as is_first_time_month_churn
        ,cast(null as int) as is_first_time_us_trade_inactive
        ,cast(null as int) as is_first_time_sa_trade_inactive
        ,cast(null as int) as is_first_time_all_trade_inactive
        ,cast(null as int) as is_first_time_us_trade_churn
        ,cast(null as int) as is_first_time_sa_trade_churn
        ,cast(null as int) as is_first_time_all_trade_churn

        ,coalesce(a10.assets_in_balance_sar_current_day,0) as assets_in_balance_sar_current_day
        ,coalesce(a10.assets_in_balance_sar_current_week,0) as assets_in_balance_sar_current_week
        ,coalesce(a10.assets_in_balance_sar_current_month,0) as assets_in_balance_sar_current_month
        ,coalesce(a10.assets_out_balance_sar_current_day,0) as assets_out_balance_sar_current_day
        ,coalesce(a10.assets_out_balance_sar_current_week,0) as assets_out_balance_sar_current_week
        ,coalesce(a10.assets_out_balance_sar_current_month,0) as assets_out_balance_sar_current_month
        ,coalesce(a10.assets_in_times_current_day,0) as assets_in_times_current_day
        ,coalesce(a10.assets_in_times_current_week,0) as assets_in_times_current_week
        ,coalesce(a10.assets_in_times_current_month,0) as assets_in_times_current_month
        ,coalesce(a10.assets_out_times_current_day,0) as assets_out_times_current_day
        ,coalesce(a10.assets_out_times_current_week,0) as assets_out_times_current_week
        ,coalesce(a10.assets_out_times_current_month,0) as assets_out_times_current_month
        ,coalesce(a7.last_assets_out_assets_in_times,0) as last_assets_out_assets_in_times
        ,coalesce(a8.last_assets_out_trade_count,0) as last_assets_out_trade_count

        ,a2.execution_date as event_time
        ,date_sub(a2.execution_date, dayofweek(a2.execution_date) - 1) as first_date_of_this_week
        ,if(dayofweek(a2.execution_date)=7, 1, 0) as is_end_date_of_this_week
        ,if(a2.execution_date = last_day(date_format(a2.execution_date, 'yyyy-MM-dd')), 1, 0) as is_end_date_of_this_month
        ,a2.execution_date as ds
from sahm_dws.dws_sas_pty_user_info_df a1
cross join execution_date_table a2
left join ads_sa_data_client_user_churn_event_is_onlysell_giftedstock a3
on a1.member_id=a3.member_id and a3.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_is_day_churn a4
on a1.member_id=a4.member_id and a4.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_is_week_churn a5
on a1.member_id=a5.member_id and a5.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_is_month_churn a6
on a1.member_id=a6.member_id and a6.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_last_assets_out_assets_in_times a7
on a1.member_id=a7.member_id and a7.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_last_assets_out_trade_count a8
on a1.member_id=a8.member_id and a8.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_trade_stat a9
on a1.member_id=a9.member_id and a9.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_asset_in_out_stat a10
on a1.member_id=a10.member_id and a10.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_is_trade_inactive a11
on a1.member_id=a11.member_id and a11.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_is_trade_churn a12
on a1.member_id=a12.member_id and a12.execution_date=a2.execution_date
left join ads_sa_data_client_user_churn_event_trade_commission a13
on a1.member_id=a13.member_id and a13.execution_date=a2.execution_date
where a1.open_date is not null
and a1.open_date<='{end_date}'
    """




    insert_sql = f"""
with union_data_all_table as (
    select member_id
           ,sell_giftedstock_count
           ,last_assets_in_date
           ,last_trade_date
           ,his_traded_commission
           ,is_onlysell_giftedstock
           ,is_day_churn
           ,is_week_churn
           ,is_month_churn
           ,is_us_trade_inactive
           ,is_sa_trade_inactive
           ,is_all_trade_inactive
           ,is_us_trade_churn
           ,is_sa_trade_churn
           ,is_all_trade_churn
           ,is_first_time_day_churn
           ,is_first_time_week_churn
           ,is_first_time_month_churn
           ,is_first_time_us_trade_inactive
           ,is_first_time_sa_trade_inactive
           ,is_first_time_all_trade_inactive
           ,is_first_time_us_trade_churn
           ,is_first_time_sa_trade_churn
           ,is_first_time_all_trade_churn
           ,assets_in_balance_sar_current_day
           ,assets_in_balance_sar_current_week
           ,assets_in_balance_sar_current_month
           ,assets_out_balance_sar_current_day
           ,assets_out_balance_sar_current_week
           ,assets_out_balance_sar_current_month
           ,assets_in_times_current_day
           ,assets_in_times_current_week
           ,assets_in_times_current_month
           ,assets_out_times_current_day
           ,assets_out_times_current_week
           ,assets_out_times_current_month
           ,last_assets_out_assets_in_times
           ,last_assets_out_trade_count
           ,event_time
           ,first_date_of_this_week
           ,is_end_date_of_this_week
           ,is_end_date_of_this_month
           ,ds
    from sahm_ads.ads_sa_data_client_user_churn_event_di
    where ds<'{start_date}'
    union all
    select member_id
           ,sell_giftedstock_count
           ,last_assets_in_date
           ,last_trade_date
           ,his_traded_commission
           ,is_onlysell_giftedstock
           ,is_day_churn
           ,is_week_churn
           ,is_month_churn
           ,is_us_trade_inactive
           ,is_sa_trade_inactive
           ,is_all_trade_inactive
           ,is_us_trade_churn
           ,is_sa_trade_churn
           ,is_all_trade_churn
           ,is_first_time_day_churn
           ,is_first_time_week_churn
           ,is_first_time_month_churn
           ,is_first_time_us_trade_inactive
           ,is_first_time_sa_trade_inactive
           ,is_first_time_all_trade_inactive
           ,is_first_time_us_trade_churn
           ,is_first_time_sa_trade_churn
           ,is_first_time_all_trade_churn
           ,assets_in_balance_sar_current_day
           ,assets_in_balance_sar_current_week
           ,assets_in_balance_sar_current_month
           ,assets_out_balance_sar_current_day
           ,assets_out_balance_sar_current_week
           ,assets_out_balance_sar_current_month
           ,assets_in_times_current_day
           ,assets_in_times_current_week
           ,assets_in_times_current_month
           ,assets_out_times_current_day
           ,assets_out_times_current_week
           ,assets_out_times_current_month
           ,last_assets_out_assets_in_times
           ,last_assets_out_trade_count
           ,event_time
           ,first_date_of_this_week
           ,is_end_date_of_this_week
           ,is_end_date_of_this_month
           ,ds
    from ads_sa_data_client_user_churn_event_result
    where ds>='{start_date}' and ds<='{end_date}'
),history_state_table as (
    select
        *
       ,max(is_day_churn) over(partition by member_id order by ds asc rows between unbounded preceding and current row  ) as history_is_day_churn_max
       ,max(if(is_end_date_of_this_week=1,is_week_churn,0)) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_week_churn_max
       ,max(if(is_end_date_of_this_month=1,is_month_churn,0)) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_month_churn_max
       ,max(is_all_trade_inactive) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_all_trade_inactive_max
       ,max(is_us_trade_inactive) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_us_trade_inactive_max
       ,max(is_sa_trade_inactive) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_sa_trade_inactive_max
       ,max(is_all_trade_churn) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_all_trade_churn_max
       ,max(is_us_trade_churn) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_us_trade_churn_max
       ,max(is_sa_trade_churn) over(partition by member_id order by ds asc rows between unbounded preceding and current row) as history_is_sa_trade_churn_max
    from union_data_all_table
)
insert overwrite table sahm_ads.ads_sa_data_client_user_churn_event_di partition(ds)
select member_id
       ,sell_giftedstock_count
       ,last_assets_in_date
       ,last_trade_date
       ,his_traded_commission
       ,is_onlysell_giftedstock
       ,is_day_churn
       ,is_week_churn
       ,is_month_churn
       ,is_us_trade_inactive
       ,is_sa_trade_inactive
       ,is_all_trade_inactive
       ,is_us_trade_churn
       ,is_sa_trade_churn
       ,is_all_trade_churn
       ,if(is_history_day_churn=0 and is_day_churn=1,1,0) as is_first_time_day_churn
       ,if(is_history_week_churn=0  and is_week_churn=1,1,0) as is_first_time_week_churn
       ,if(is_history_month_churn=0  and is_month_churn=1,1,0) as is_first_time_month_churn
       ,if(is_history_us_trade_inactive=0 and is_us_trade_inactive=1,1,0) as is_first_time_us_trade_inactive
       ,if(is_history_sa_trade_inactive=0 and is_sa_trade_inactive=1,1,0) as is_first_time_sa_trade_inactive
       ,if(is_history_all_trade_inactive=0 and is_all_trade_inactive=1,1,0) as is_first_time_all_trade_inactive
       ,if(is_history_us_trade_churn=0 and is_us_trade_churn=1,1,0) as is_first_time_us_trade_churn
       ,if(is_history_sa_trade_churn=0 and is_sa_trade_churn=1,1,0) as is_first_time_sa_trade_churn
       ,if(is_history_all_trade_churn=0 and is_all_trade_churn=1,1,0) as is_first_time_all_trade_churn
       ,assets_in_balance_sar_current_day
       ,assets_in_balance_sar_current_week
       ,assets_in_balance_sar_current_month
       ,assets_out_balance_sar_current_day
       ,assets_out_balance_sar_current_week
       ,assets_out_balance_sar_current_month
       ,assets_in_times_current_day
       ,assets_in_times_current_week
       ,assets_in_times_current_month
       ,assets_out_times_current_day
       ,assets_out_times_current_week
       ,assets_out_times_current_month
       ,last_assets_out_assets_in_times
       ,last_assets_out_trade_count
       ,concat(ds,' 00:00:00') as event_time
       ,first_date_of_this_week
       ,is_end_date_of_this_week
       ,is_end_date_of_this_month
       ,now() as updated_time
       ,ds
from (
    select *
            ,lag(history_is_day_churn_max,1,0) over(partition by member_id order by ds asc) as is_history_day_churn
            ,lag(history_is_week_churn_max,1,0) over(partition by member_id order by ds asc) as is_history_week_churn
            ,lag(history_is_month_churn_max,1,0) over(partition by member_id order by ds asc) as is_history_month_churn
            ,lag(history_is_all_trade_inactive_max,1,0) over(partition by member_id order by ds asc) as is_history_all_trade_inactive
            ,lag(history_is_us_trade_inactive_max,1,0) over(partition by member_id order by ds asc) as is_history_us_trade_inactive
            ,lag(history_is_sa_trade_inactive_max,1,0) over(partition by member_id order by ds asc) as is_history_sa_trade_inactive
            ,lag(history_is_all_trade_churn_max,1,0) over(partition by member_id order by ds asc) as is_history_all_trade_churn
            ,lag(history_is_us_trade_churn_max,1,0) over(partition by member_id order by ds asc) as is_history_us_trade_churn
            ,lag(history_is_sa_trade_churn_max,1,0) over(partition by member_id order by ds asc) as is_history_sa_trade_churn
    from history_state_table
)a
where ds>='{start_date}'
and ds<='{end_date}'
        """

    ####==========================================================================Code========================================================================================================####

    # Create temporary view
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    df1=spark.sql(ads_sa_data_client_user_churn_event_execution_date)
    df1.cache()
    df1.createOrReplaceTempView("ads_sa_data_client_user_churn_event_execution_date")
    df1.count()

    df2=spark.sql(ads_sa_data_client_user_churn_event_user_profile_asset)
    df2.persist(StorageLevel(True, True, False, True))
    df2.createOrReplaceTempView("ads_sa_data_client_user_churn_event_user_profile_asset")
    df2.count()

    df3=spark.sql(ads_sa_data_client_user_churn_event_asset_in_out)
    df3.persist(StorageLevel(True, True, False, True))
    df3.createOrReplaceTempView("ads_sa_data_client_user_churn_event_asset_in_out")
    df3.count()

    df4=spark.sql(ads_sa_data_client_user_churn_event_trade_data)
    df4.persist(StorageLevel(True, True, False, True))
    df4.createOrReplaceTempView("ads_sa_data_client_user_churn_event_trade_data")
    df4.count()

    df5=spark.sql(ads_sa_data_client_user_churn_event_trade_entrust_data)
    df5.persist(StorageLevel(True, True, False, True))
    df5.createOrReplaceTempView("ads_sa_data_client_user_churn_event_trade_entrust_data")
    df5.count()


    spark.sql(ads_sa_data_client_user_churn_event_asset_in_out_stat).createOrReplaceTempView("ads_sa_data_client_user_churn_event_asset_in_out_stat")
    spark.sql(ads_sa_data_client_user_churn_event_last_assets_out_assets_in_times).createOrReplaceTempView("ads_sa_data_client_user_churn_event_last_assets_out_assets_in_times")
    spark.sql(ads_sa_data_client_user_churn_event_trade_commission).createOrReplaceTempView("ads_sa_data_client_user_churn_event_trade_commission")
    spark.sql(ads_sa_data_client_user_churn_event_trade_stat_daily).createOrReplaceTempView("ads_sa_data_client_user_churn_event_trade_stat_daily")
    spark.sql(ads_sa_data_client_user_churn_event_trade_stat).createOrReplaceTempView("ads_sa_data_client_user_churn_event_trade_stat")
    spark.sql(ads_sa_data_client_user_churn_event_last_assets_out_trade_count).createOrReplaceTempView("ads_sa_data_client_user_churn_event_last_assets_out_trade_count")
    spark.sql(ads_sa_data_client_user_churn_event_sell_giftedstock).createOrReplaceTempView("ads_sa_data_client_user_churn_event_sell_giftedstock")
    spark.sql(ads_sa_data_client_user_churn_event_is_onlysell_giftedstock).createOrReplaceTempView("ads_sa_data_client_user_churn_event_is_onlysell_giftedstock")
    spark.sql(ads_sa_data_client_user_churn_event_is_day_churn).createOrReplaceTempView("ads_sa_data_client_user_churn_event_is_day_churn")
    spark.sql(ads_sa_data_client_user_churn_event_is_week_churn).createOrReplaceTempView("ads_sa_data_client_user_churn_event_is_week_churn")
    spark.sql(ads_sa_data_client_user_churn_event_is_month_churn).createOrReplaceTempView("ads_sa_data_client_user_churn_event_is_month_churn")
    spark.sql(ads_sa_data_client_user_churn_event_is_trade_inactive).createOrReplaceTempView("ads_sa_data_client_user_churn_event_is_trade_inactive")
    spark.sql(ads_sa_data_client_user_churn_event_is_trade_churn).createOrReplaceTempView("ads_sa_data_client_user_churn_event_is_trade_churn")
    spark.sql(ads_sa_data_client_user_churn_event_result).createOrReplaceTempView("ads_sa_data_client_user_churn_event_result")


    spark.sql(insert_sql)


main()

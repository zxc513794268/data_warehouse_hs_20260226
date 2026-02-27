-- **************************************************************************************************
-- 程序名称 : ads_sa_data_client_user_churn_event_di.py
-- 程序版本 : V1.00
-- 功能描述 : ads层开发脚本StorageLevel
-- 业务描述 : 沙特只卖出赠股和沉默流失行为事件
-- 参数描述 :
-- 执行频率 ：每日
-- @Author : richard.liu
-- @Time   : 2025.11.17
-- 总共依赖7张表
-- dwd(1张):
-- 1:sahm_dwd.dwd_sa_mkt_coupon_exchange_record_df
-- dws(4张):
-- 2:sahm_dws.dws_sas_trd_client_success_entrust_di  没合单,没有费用相关的   两个表都是成交的
-- 3:sahm_dws.dws_sas_trd_client_trade_success_detail_di 合单,有费用相关的(1笔下单多笔成交合为一个)
-- 4:sahm_dws.dws_sas_trd_client_asset_jour_inf_di
-- 5:sahm_dws.dws_sas_pty_user_info_df
-- ads(1张):
-- 6:sahm_ads.ads_sa_user_profile_asset_attribute_di
-- dim(1张):
-- 7:sahm_dim.dim_sa_pub_settle_exchange_rate_df

--拿到交易已成交数据  只扫一次全表
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_data;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_data stored as parquet as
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
;

drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_entrust_data;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_entrust_data stored as parquet as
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
;


drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out stored as parquet as
select  member_id
        ,business_type
        ,actual_balance
        ,occur_time
        ,money_type
        ,ds
from sahm_dws.dws_sas_trd_client_asset_jour_inf_di
where ds='2025-11-20'
;


drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date stored as parquet as
select date_add('2025-01-01', i) as execution_date
from (
    select explode(sequence(0, datediff('2025-01-31', '2025-01-01'))) as i
) a
;

--准备原始数据 start
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset stored as parquet as
SELECT init_date as ds
     , member_id
     , SUM(current_net_balance * rate)                       AS current_net_balance
FROM (
         SELECT ai.init_date
              , ai.member_id
              , ai.current_net_balance
              , IF(ai.money_type = 'SAR', 1, er.rate) AS rate
         FROM sahm_dws.dws_sas_ast_client_asset_inf_di ai
         LEFT JOIN (
         SELECT balance_log_date
             , origin_currency
             , rate
        FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
        WHERE balance_log_date <= '2025-01-31'
          AND exchange_rate_type = 2
          AND dest_currency = 'SAR'
          AND calculate_method = 0
          AND data_status = 1
        GROUP BY balance_log_date
               , origin_currency
               , rate
         ) er
         ON ai.init_date = er.balance_log_date AND ai.money_type = er.origin_currency
         WHERE ai.ds BETWEEN '2025-01-01' AND '2025-01-31'
     )
GROUP BY init_date
       , member_id
;

--出入资相关






--准备原始数据 end

--出入资相关统计
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat stored as parquet as
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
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
         from tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out a1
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
       ;


--最后一次出资后截止到当日的入资次数
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_last_assets_out_assets_in_times;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_last_assets_out_assets_in_times stored as parquet as
with last_assets_out_time_table as (
    select member_id
            ,execution_date
            ,last_assets_out_time
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat
)
select a1.member_id
        ,a2.execution_date
        ,sum(if(date_format(a1.occur_time,'yyyy-MM-dd HH:mm:ss')>a2.last_assets_out_time and  date_format(a1.occur_time,'yyyy-MM-dd')<=a2.execution_date,1 ,0)) as last_assets_out_assets_in_times
from tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out a1
join last_assets_out_time_table a2
on a1.member_id=a2.member_id
where a1.business_type in (1,3)
group by a1.member_id,a2.execution_date
;



--交易相关
--算佣金  比较特殊 不用剔除 a1.security_type <> 8192 or (a1.security_type = 8192 and a1.flag_bit & (2 + 4 + 8) = 0
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_commission;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_commission stored as parquet as
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
),daily_commission_income_table as (
    select a1.trade_date
           ,a1.member_id
           ,sum(if(a1.money_type = 'SAR' ,a1.fare0,a1.fare0*a2.rate)) as daily_commission_income
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_data a1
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
;

--按天交易统计
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat_daily;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat_daily stored as parquet as
select a1.member_id
        ,a1.trade_date as trade_date
        ,a1.exchange_type
        ,sum(entrust_cnt) as entrust_cnt_sum
from tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_data a1
where  (a1.security_type <> 8192 or (a1.security_type = 8192 and a1.flag_bit & (2 + 4 + 8) = 0))
group by a1.member_id,a1.trade_date,a1.exchange_type
;

--最后一次分市场交易日期,累计交易笔数,交易间隔天数  75000521
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat stored as parquet as
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
),total_trade_count_table as (
    select a1.member_id
            ,a2.execution_date
            ,sum(if(a1.trade_date<=a2.execution_date,a1.entrust_cnt_sum,0)) as total_trade_count
            ,sum(if(a1.trade_date<=a2.execution_date and a1.exchange_type = 'P',a1.entrust_cnt_sum,0)) as total_trade_count_us
            ,sum(if(a1.trade_date<=a2.execution_date and a1.exchange_type = 'SA',a1.entrust_cnt_sum,0)) as total_trade_count_sa
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat_daily  a1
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
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_entrust_data a1
    cross join execution_date_table a2
    where  (a1.stock_type <> 8192 or (a1.stock_type = 8192 and a1.flag_bit & (2 + 4 + 8) = 0))
    and a1.status in (1,5)
    group by a1.member_id,a2.execution_date
)b1
join total_trade_count_table b2
on b1.member_id=b2.member_id and b1.execution_date=b2.execution_date
;



--最后一次出资后截止到当日的交易笔数
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_last_assets_out_trade_count;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_last_assets_out_trade_count stored as parquet as
with last_assets_out_date_table as (
    select member_id
            ,execution_date
            ,last_assets_out_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat
)
select a1.member_id
        ,a2.execution_date
        ,sum(a1.entrust_cnt_sum) as last_assets_out_trade_count
from tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat_daily a1
join last_assets_out_date_table a2
on a1.member_id=a2.member_id and a1.trade_date>a2.last_assets_out_date and a1.trade_date<=a2.execution_date
group by a1.member_id,a2.execution_date
;

--卖赠股相关
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_sell_giftedstock;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_sell_giftedstock stored as parquet as
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
),daily_sell_giftedstock_count_table as (
    select a1.member_id
            ,a1.trade_date
            ,sum(a1.entrust_cnt)                                                            as total_trade_count
            ,sum(if(a1.entrust_bs=2 and a2.member_id is not null,a1.entrust_cnt,0))         as sell_giftedstock_count
            ,max(if(a1.entrust_bs=2 and a2.member_id is not null,a1.trade_date,null))       as last_sell_giftedstock_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_data a1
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
;


--筛选出只卖出赠股行为符合条件用户
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_onlysell_giftedstock;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_onlysell_giftedstock stored as parquet as
select a1.member_id
        ,a1.execution_date
        ,a1.his_sell_giftedstock_count as sell_giftedstock_count
        ,a3.last_assets_in_date -- 最后一次入资日期
        ,a1.last_sell_giftedstock_date
        ,1 as is_onlysell_giftedstock
from tmp_sahm_ads.ads_sa_data_client_user_churn_event_sell_giftedstock a1
join tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset a2
on a1.member_id=a2.member_id and a1.execution_date=a2.ds
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat a3
on a1.member_id=a3.member_id and a1.execution_date=a3.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat a4
on a1.member_id=a4.member_id and a1.execution_date=a4.execution_date
where a1.his_sell_giftedstock_count=a1.his_trade_count
and a2.current_net_balance<10
and (a3.last_assets_in_date<=a1.last_sell_giftedstock_date or a3.last_assets_in_date is null)
and a1.his_trade_count>0
;




--日流失用户  当日有出资且当日资产净值<10SAR的人数
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_day_churn;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_day_churn stored as parquet as
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
)
select b1.member_id
        ,b1.execution_date
       ,'1' as is_day_churn
from (
    select a1.member_id
            ,a2.execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out a1 --每天全量
    cross join execution_date_table a2
    where a1.business_type in (2,4)  --出资
    and date_format(a1.occur_time,'yyyy-MM-dd')=a2.execution_date
    group by a1.member_id,a2.execution_date
) b1
join tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset b2
on b1.member_id=b2.member_id and b1.execution_date=b2.ds
where b2.current_net_balance<10
;

--周流失 当周有出资且当周周末期末资产<10SAR 当周:周日-周六
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_week_churn;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_week_churn stored as parquet as
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
)
select b1.member_id
        ,b1.execution_date
       ,'1' as is_week_churn
from (
    select a1.member_id
            ,a2.execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out a1 --每天全量
    cross join execution_date_table a2
    where a1.business_type in (2,4)  --出资
    and date_format(a1.occur_time,'yyyy-MM-dd') between date_sub(a2.execution_date, dayofweek(a2.execution_date) - 1) and a2.execution_date
    group by a1.member_id,a2.execution_date
) b1
join tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset b2
on b1.member_id=b2.member_id and b1.execution_date=b2.ds
where b2.current_net_balance<10
;


--月流失 当月有出资且当月月末期末资产<10SAR 当月:1号-当月最后一天
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_month_churn;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_month_churn stored as parquet as
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
)
select b1.member_id
        ,b1.execution_date
       ,'1' as is_month_churn
from (
    select a1.member_id
            ,a2.execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out a1 --每天全量
    cross join execution_date_table a2
    where a1.business_type in (2,4)  --出资
    and date_format(a1.occur_time,'yyyy-MM-dd') between trunc(a2.execution_date, 'mm') and a2.execution_date
    group by a1.member_id,a2.execution_date
) b1
join tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset b2
on b1.member_id=b2.member_id and b1.execution_date=b2.ds
where b2.current_net_balance<10
;


--交易沉默
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_trade_inactive;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_trade_inactive stored as parquet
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
from tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset a1
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat a2
on a1.member_id=a2.member_id  and a1.ds=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat a3
on a1.member_id=a3.member_id  and a1.ds=a3.execution_date
where a1.current_net_balance>50
and datediff(a1.ds,a2.last_assets_in_date)>=30
;


--交易流失
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_trade_churn;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_trade_churn stored as parquet
select a1.ds as execution_date
        ,a1.member_id
        ,if(datediff(a1.ds,a3.last_trade_date)>=30,1,0) as is_all_trade_churn
        ,if(datediff(a1.ds,a3.last_trade_date_us)>=30,1,0) as is_us_trade_churn
        ,if(datediff(a1.ds,a3.last_trade_date_sa)>=30,1,0) as is_sa_trade_churn
from tmp_sahm_ads.ads_sa_data_client_user_churn_event_user_profile_asset a1
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat a2
on a1.member_id=a2.member_id  and a1.ds=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat a3
on a1.member_id=a3.member_id  and a1.ds=a3.execution_date
where a1.current_net_balance<=50
and datediff(a1.ds,a2.last_assets_in_date)>=15
;


--除了首次之外的字段都计算 出来
drop table if exists tmp_sahm_ads.ads_sa_data_client_user_churn_event_result;
create table tmp_sahm_ads.ads_sa_data_client_user_churn_event_result stored as parquet
with execution_date_table as (
    select execution_date
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_execution_date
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
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_onlysell_giftedstock a3
on a1.member_id=a3.member_id and a3.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_day_churn a4
on a1.member_id=a4.member_id and a4.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_week_churn a5
on a1.member_id=a5.member_id and a5.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_month_churn a6
on a1.member_id=a6.member_id and a6.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_last_assets_out_assets_in_times a7
on a1.member_id=a7.member_id and a7.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_last_assets_out_trade_count a8
on a1.member_id=a8.member_id and a8.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_stat a9
on a1.member_id=a9.member_id and a9.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_asset_in_out_stat a10
on a1.member_id=a10.member_id and a10.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_trade_inactive a11
on a1.member_id=a11.member_id and a11.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_is_trade_churn a12
on a1.member_id=a12.member_id and a12.execution_date=a2.execution_date
left join tmp_sahm_ads.ads_sa_data_client_user_churn_event_trade_commission a13
on a1.member_id=a13.member_id and a13.execution_date=a2.execution_date
where a1.open_date is not null
and a1.open_date<='2025-01-31'
;

--最终结果表
--填充是否首次
set hive.exec.dynamic.partition.mode=nonstrict;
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
    where ds<'2025-01-01'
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
    from tmp_sahm_ads.ads_sa_data_client_user_churn_event_result
    where ds>='2025-01-01' and ds<='2025-01-31'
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
where ds>='2025-01-01'
and ds<='2025-01-31'
;



spark-submit --master yarn  --deploy-mode client  --queue hive  --driver-memory  2g --executor-memory 4g --executor-cores 2  --name SYNC-SR_ads_sa_data_client_user_churn_event_di_2025-10 --conf spark.dynamicAllocation.maxExecutors=5 --class com.hst.onedata.application.HiveToStarRocks oss://sahm-hs-onedata-prod/airflow/template/starrocks/HiveToSR-jar-with-dependencies.jar  hiveDataBase=sahm_ads#hiveTable=ads_sa_data_client_user_churn_event_di#inFile=#querySql="SELECT member_id ,ds ,sell_giftedstock_count ,last_assets_in_date,last_trade_date ,his_traded_commission ,is_onlysell_giftedstock ,is_day_churn ,is_week_churn ,is_month_churn ,is_us_trade_inactive ,is_sa_trade_inactive ,is_all_trade_inactive ,is_us_trade_churn ,is_sa_trade_churn ,is_all_trade_churn ,is_first_time_day_churn ,is_first_time_week_churn ,is_first_time_month_churn ,is_first_time_us_trade_inactive ,is_first_time_sa_trade_inactive ,is_first_time_all_trade_inactive ,is_first_time_us_trade_churn ,is_first_time_sa_trade_churn ,is_first_time_all_trade_churn ,assets_in_balance_sar_current_day ,assets_in_balance_sar_current_week ,assets_in_balance_sar_current_month ,assets_out_balance_sar_current_day ,assets_out_balance_sar_current_week ,assets_out_balance_sar_current_month ,assets_in_times_current_day ,assets_in_times_current_week ,assets_in_times_current_month ,assets_out_times_current_day ,assets_out_times_current_week ,assets_out_times_current_month ,last_assets_out_assets_in_times ,last_assets_out_trade_count ,event_time ,first_date_of_this_week ,is_end_date_of_this_week ,is_end_date_of_this_month,updated_time FROM sahm_ads.ads_sa_data_client_user_churn_event_di where ds >= '2025-01-01' and ds <='2025-01-31' "#srWhere=#srDataBase=temp#srTable=ads_sa_data_client_user_churn_event_di#srCol=#preSql=#postSql="select count(1) from temp.ads_sa_data_client_user_churn_event_di where ds >= '2025-01-01' and ds <= '2025-01-31'"#batchSize=10000#username=bdp_prod#password=yFjE6kSDrRS8cpE5#jdbcUrl=jdbc:mysql://10.87.42.55:9030,10.87.42.56:9030,10.87.42.57:9030#host=10.87.42.55#httpPort=8030#isNumCheck=1#
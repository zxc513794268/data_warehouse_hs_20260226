#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_turnover_listing_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : Saudi Arabia No.49 report
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Kaden
# Create Date           : 2023-07-01
# Data Source           : dws_sas_trd_client_trade_success_detail_di,dws_sas_ast_client_fund_inf_di,dws_sas_pty_account_base_info_di,dim_sa_pub_settle_exchange_rate_df,dim_sa_pub_trade_date_df
# Log                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime


def main():
    last_date = str(sys.argv[1])
    target_table = 'sahm_ads.ads_sa_bss_report_turnover_listing_di'
    source_table = 'sahm_dws.dws_sas_trd_client_trade_success_detail_di'
    t_asset_money_balance_pat = 'sahm_dws.dws_sas_ast_client_fund_inf_di'
    t_account_base_info = 'sahm_dws.dws_sas_pty_account_base_info_di'
    t_exchange_rate = 'sahm_dim.dim_sa_pub_settle_exchange_rate_df'
    t_trade_date = 'sahm_dim.dim_sa_pub_trade_date_df'

    with SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate() as spark:
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")

        # Get the last trading date of the Saudi Arabia stock
        last_trade_date = spark.sql(
            f"""select max(trade_date) as last_trade_date from {t_trade_date} where trade_date< '{last_date}' and sa_trade_status <> '0'""").select(
            "last_trade_date").rdd.max()[0]

        for start_date in (last_date, last_trade_date):
            # Book rate
            spark.sql(f"""select origin_money_type,rate from sahm_dim.dim_sa_pub_settle_exchange_rate_df
                where balance_log_date = '{start_date}' and exchange_rate_type=1 and  calculate_method = 0 and dest_money_type = 32
            union all
            select 32 as origin_money_type,1 as rate""").createOrReplaceTempView('t_plat_rate')

            spark.sql(f"""select origin_money_type,rate from sahm_dim.dim_sa_pub_settle_exchange_rate_df
                where balance_log_date = '{start_date}' and exchange_rate_type=2 and  calculate_method = 0 and dest_money_type = 32
            union all
            select 32 as origin_money_type,1 as rate""").createOrReplaceTempView('t_book_rate')

            spark.sql(f"""select origin_money_type,rate from sahm_dim.dim_sa_pub_settle_exchange_rate_df
                where balance_log_date = '{start_date}' and exchange_rate_type=3 and  calculate_method = 0 and dest_money_type = 32
            union all
            select 32 as origin_money_type,1 as rate""").createOrReplaceTempView('t_spot_rate')

            spark.sql(
                f"""select distinct origin_money_type,origin_currency from sahm_dim.dim_sa_pub_settle_exchange_rate_df  where balance_log_date='{start_date}'""").createOrReplaceTempView(
                't_money_type_exchange')

            tmp_client_trade_success_base_inf = f"""
                    select
                        fund_account,
                        account_owner_id,
                        asset_account_id,
                        case 
                            when exchange_type = 'SA' then 8
                            when exchange_type = 'P' then 2
                            else 1
                        end as market,
                        money_type as currency,
                        coalesce(t2.origin_money_type,0) as money_type,
                        trade_platform,
                        balance_log_date,
                        trade_date,
                        fare0,
                        balance,
                        entrust_bs
                    from {source_table} t1
                    left join  t_money_type_exchange t2
                    on t1.money_type = t2.origin_currency
                    where ds = '{start_date}' and stock_type != 'OPTION'
            """

            tmp_client_trade_success_sum = f"""
                    select
                        fund_account,
                        account_owner_id,
                        asset_account_id,
                        market,
                        currency,
                        money_type,
                        trade_platform,
                        balance_log_date,
                        max(trade_date) as trade_date,
                        sum(fare0) as commission,
                        sum(balance) as turnover,
                        count(if(entrust_bs in (1,3),1,NULL)) as buy_times,
                        count(if(entrust_bs in (2,4),1,NULL)) as sell_times
                    from tmp_success_base_inf 
                    group by fund_account, account_owner_id, asset_account_id, market, currency, money_type, trade_platform, balance_log_date
            """

            tmp_branch_holding_detail_inf = f"""
                    select
                    '{start_date}' as report_date,
                    a.trade_date,
                    a.market,
                    a.money_type as currency,
                    a.account_owner_id,
                    a.asset_account_id,
                    a.fund_account,
                    c.org_flag as client_org_flag,
                    c.english_name,
                    c.chinese_name,
                    c.money_account_category as account_category,
                    c.owner_open_date,
                    a.commission,
                    a.turnover,
                    case
                        when a.buy_times is null then 0
                        else a.buy_times
                    end as buy_count,
                    case
                        when a.sell_times is null then 0
                        else a.sell_times
                    end as sell_count,
                    case 
                        when b.credit_limit is null then 0
                        else b.credit_limit * br.rate
                    end as book_trading_limit,
                    case
                        when b.margin_limit is null then 0
                        when b.margin_limit is not null and c.money_account_category != 3  then b.margin_limit * br.rate
                        when b.margin_limit is not null and c.money_account_category = 3 and b.margin_status in (2,3,4,6) then b.margin_limit * br.rate
                        else 0
                    end as book_credit_limit,
                    case 
                        when b.credit_limit is null then 0
                        else b.credit_limit * sr.rate
                    end as spot_trading_limit,
                    case
                        when b.margin_limit is null then 0
                        when b.margin_limit is not null and c.money_account_category != 3  then b.margin_limit * sr.rate
                        when b.margin_limit is not null and c.money_account_category = 3 and b.margin_status in (2,3,4,6)  then b.margin_limit * sr.rate
                        else 0
                    end as spot_credit_limit,
                    case 
                        when b.credit_limit is null then 0
                        else b.credit_limit * pr.rate
                    end as plat_trading_limit,
                    case
                        when b.margin_limit is null then 0
                        when b.margin_limit is not null and c.money_account_category != 3   then b.margin_limit * pr.rate
                        when b.margin_limit is not null and c.money_account_category = 3 and b.margin_status in (2,3,4,6) then b.margin_limit * pr.rate
                        else 0
                    end as plat_credit_limit,
                    a.trade_date as last_trade_date,
                    '1000' as adviser_code,
                    current_timestamp as create_time,
                    current_timestamp as update_time,
                    a.trade_platform,
                    a.balance_log_date,
                    '{start_date}' as ds
                    from tmp_success_sum a
                    left join t_plat_rate pr
                        on a.money_type = pr.origin_money_type
                    left join t_book_rate br  
                        on a.money_type = br.origin_money_type
                    left join t_spot_rate sr
                        on a.money_type = sr.origin_money_type
                    left join (select
                                    fund_account,
                                    money_type,
                                    margin_status,
                                    credit_limit,
                                    margin_limit
                               from {t_asset_money_balance_pat}
                               where ds='{start_date}'
                    ) b on b.fund_account = a.fund_account and b.money_type = a.currency
                    left join (select
                                  fund_account,
                                  org_flag,
                                  english_name,
                                  chinese_name,
                                  money_account_category,
                                  owner_open_date
                              from {t_account_base_info}
                              where ds = '{start_date}'
                    ) c on c.fund_account = a.fund_account
            """

            spark.sql(tmp_client_trade_success_base_inf).createOrReplaceTempView("tmp_success_base_inf")
            spark.sql(tmp_client_trade_success_sum).createOrReplaceTempView("tmp_success_sum")

            spark.sql(f"insert overwrite table {target_table} partition(ds)"
                      + "\n"
                      + tmp_branch_holding_detail_inf)


if __name__ == '__main__':
    main()

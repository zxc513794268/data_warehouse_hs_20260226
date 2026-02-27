#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_user_profile_asset_attribute_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm用户标签体系建设-资产主题数据
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : junpeng.quan
# Create Date           : 2024-05-23
# Data Source           :
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    start_date = sys.argv[1]
    end_date = start_date

    dwd = 'sahm_dwd'
    dim = 'sahm_dim'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    ads_sa_user_profile_asset_attribute_di = 'ads_sa_user_profile_asset_attribute_di'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    dws_sas_ast_client_asset_inf_di = 'dws_sas_ast_client_asset_inf_di'
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di'
    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'
    dim_sa_pub_trade_date_df = "dim_sa_pub_trade_date_df"

    spark = SparkSession.builder.appName(ads_sa_user_profile_asset_attribute_di).enableHiveSupport().getOrCreate()

    # 汇率
    settle_exchange_rate = f"""
    SELECT  balance_log_date
           ,origin_currency
           ,rate
    FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE balance_log_date <= '{end_date}'
    AND exchange_rate_type = 2
    AND dest_currency = 'SAR'
    AND calculate_method = 0
    AND data_status = 1
    GROUP BY balance_log_date
            ,origin_currency
            ,rate;
    """

    # 用户资产
    asset_inf = f"""
    SELECT  init_date
           ,member_id
           ,SUM(stock_balance * rate)        AS stock_balance
           ,SUM(fund_balance * rate)         AS fund_balance
           ,SUM(onload_balance * rate)       AS onload_balance
           ,SUM(inflated_balance * rate)     AS inflated_balance
           ,SUM(freeze_balance * rate)       AS freeze_balance
           ,SUM(current_net_balance * rate)  AS current_net_balance
           ,SUM(bfo_net_balance * rate)      AS initial_net_balance
           ,SUM(bfo_stock_balance * rate)    AS initial_stock_balance
           ,SUM(bfo_fund_balance * rate)     AS initial_fund_balance
    FROM
    (
        SELECT  ai.init_date
               ,ai.member_id
               ,ai.stock_balance
               ,ai.fund_balance
               ,ai.onload_balance
               ,ai.inflated_balance
               ,ai.freeze_balance
               ,ai.current_net_balance
               ,ai.bfo_net_balance
               ,ai.bfo_stock_balance
               ,ai.bfo_fund_balance
               ,ai.net_deposit_balance
               ,ai.net_transfer_balance
               ,if(ai.money_type = 'SAR', 1, er.rate) AS rate
        FROM {dws}.{dws_sas_ast_client_asset_inf_di} ai
        LEFT JOIN settle_exchange_rate er
        ON ai.init_date = er.balance_log_date AND ai.money_type = er.origin_currency
        WHERE ai.ds BETWEEN date_sub('{start_date}', 1) AND '{end_date}' 
    )
    GROUP BY  init_date
             ,member_id;
    """

    # 用户出入金
    asset_jour = f"""
    SELECT  init_date
           ,member_id
           ,SUM(if(business_type IN (1,3),actual_balance * rate,0)) AS total_deposit_assets_amount
           ,SUM(if(business_type IN (1,3),1,0))                     AS total_deposit_assets_count
           ,SUM(if(business_type = 1,actual_balance * rate,0))      AS total_deposit_fund_amount
           ,SUM(if(business_type = 1 ,1,0))                         AS total_deposit_fund_count
           ,SUM(if(business_type = 3,actual_balance * rate,0))      AS total_stock_transfer_amount
           ,SUM(if(business_type = 3,1,0))                          AS total_stock_transfer_count
           ,SUM(if(business_type IN (2,4),actual_balance * rate,0)) AS total_withdrawal_assets_amount
           ,SUM(if(business_type IN (2,4),1,0))                     AS total_withdrawal_assets_count
           ,SUM(if(business_type = 2,actual_balance * rate,0))      AS total_withdrawal_fund_amount
           ,SUM(if(business_type = 2 ,1,0))                         AS total_withdrawal_fund_count
           ,SUM(if(business_type = 4,actual_balance * rate,0))      AS total_withdrawal_stock_amount
           ,SUM(if(business_type = 4,1,0))                          AS total_withdrawal_stock_count
           ,MIN_BY(actual_balance * rate, if(business_type = 3, occur_time, null)) AS first_stock_transfer_in_amount
           ,sum(if(substr(occur_time, 1, 10) = init_date and business_type in (2, 4), actual_balance * rate, 0)) as current_date_withdrawal_amount
    FROM
    (
        SELECT  aj.ds                                    AS init_date
               ,aj.member_id
               ,aj.business_type
               ,aj.actual_balance
               ,if(aj.money_type = 'SAR', 1, er.rate)    AS rate
               ,aj.occur_time
        FROM {dws}.{dws_sas_trd_client_asset_jour_inf_di} aj
        LEFT JOIN settle_exchange_rate er
        ON date_format(aj.occur_time, 'yyyy-MM-dd') = er.balance_log_date AND aj.money_type = er.origin_currency
        WHERE aj.ds BETWEEN '{start_date}' AND '{end_date}'
        AND aj.business_type IN (1, 2, 3, 4) 
    )
    GROUP BY  init_date
             ,member_id;
    """

    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{ads_sa_user_profile_asset_attribute_di} PARTITION(ds)
    SELECT  t.trade_date                                                      AS init_date
           ,f.member_id
           ,f.hs_no
           ,f.client_id
           ,f.bss_id
           ,f.assets_in_date                                                  AS first_asset_time
           ,f.assets_in_balance                                               AS first_asset_balance
           ,f.deposit_date                                                    AS first_deposit_time
           ,f.deposit_balance                                                 AS first_deposit_balance
           ,ai.stock_balance
           ,ai.fund_balance
           ,ai.onload_balance
           ,ai.inflated_balance
           ,ai.freeze_balance
           ,ai.current_net_balance
           ,ai.initial_net_balance
           ,ai.initial_stock_balance
           ,ai.initial_fund_balance
           ,aj.total_deposit_fund_amount - aj.total_withdrawal_fund_amount    AS net_deposit_balance
           ,aj.total_stock_transfer_amount - aj.total_withdrawal_stock_amount AS net_transfer_balance
           ,aj.total_deposit_assets_amount
           ,aj.total_deposit_assets_count
           ,aj.total_deposit_fund_amount
           ,aj.total_deposit_fund_count
           ,aj.total_stock_transfer_amount
           ,aj.total_stock_transfer_count
           ,aj.total_withdrawal_assets_amount
           ,aj.total_withdrawal_assets_count
           ,aj.total_withdrawal_fund_amount
           ,aj.total_withdrawal_fund_count
           ,aj.total_withdrawal_stock_amount
           ,aj.total_withdrawal_stock_count
           ,'system'                                                          AS created_by
           ,'system'                                                          AS updated_by
           ,current_timestamp()                                               AS created_time
           ,current_timestamp()                                               AS updated_time
           ,f.assets_out_balance                                              AS first_withdrawal_amount
           ,aj.first_stock_transfer_in_amount
           ,aj.current_date_withdrawal_amount / ai2.current_net_balance       AS withdrawal_assets_ratio
           ,f.assets_out_date                                                 AS first_withdrawal_time
           ,t.trade_date                                                      AS ds
    FROM
    (
        SELECT  trade_date
        FROM {dim}.{dim_sa_pub_trade_date_df}
        WHERE trade_date BETWEEN '{start_date}' AND '{end_date}' 
    ) t
    LEFT JOIN
    (
        SELECT  member_id
               ,hs_no
               ,client_id
               ,account_owner_id AS bss_id
               ,deposit_date
               ,deposit_balance
               ,assets_in_date
               ,assets_in_balance
               ,assets_out_balance
               ,assets_out_date
        FROM {dws}.{dws_sas_pub_user_first_data_df}
    ) f
    ON 1 = 1
    LEFT JOIN asset_inf ai
    ON t.trade_date = ai.init_date AND f.member_id = ai.member_id
    LEFT JOIN asset_jour aj
    ON t.trade_date = aj.init_date AND f.member_id = aj.member_id
    LEFT JOIN asset_inf ai2
    ON t.trade_date = date_add(ai2.init_date, 1) and f.member_id = ai2.member_id and aj.current_date_withdrawal_amount > 0 
    WHERE ai.member_id is not null or aj.member_id is not null;
    """

    spark.sql(settle_exchange_rate).createOrReplaceTempView("settle_exchange_rate")
    spark.sql(asset_inf).createOrReplaceTempView("asset_inf")
    spark.sql(asset_jour).createOrReplaceTempView("asset_jour")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

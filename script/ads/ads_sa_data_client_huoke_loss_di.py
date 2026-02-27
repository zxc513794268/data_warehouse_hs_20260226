#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_client_huoke_loss_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm获客流失
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : lin.geng
# Create Date           : 2025-09-19
# Data Source           :
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_client_huoke_loss_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter =====================================================================================####

    # defined variable
    execution_date = str(sys.argv[1])

    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    ads_sa_data_client_huoke_loss_di = 'ads_sa_data_client_huoke_loss_di'
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di'
    dws_sas_ast_client_asset_inf_di = 'dws_sas_ast_client_asset_inf_di'
    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'

    ####================================================================================================================

    def sql(date):
        # 汇率数据
        tmp_exchange_rate = f"""
            SELECT balance_log_date
                 , dest_currency
                 , origin_currency
                 , rate
            FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
            WHERE balance_log_date <= '{date}'
              AND data_status = 1
              AND exchange_rate_type = 2
              AND calculate_method = 0;
        """

        # 出入资数据
        tmp_asset_jour = f"""
            SELECT aj.member_id
                 , aj.business_type
                 , `if`(aj.money_type = 'USD', nvl(aj.actual_balance,0), nvl(aj.actual_balance,0) * er.rate) AS balance
                 , DATE_FORMAT(occur_time, 'yyyy-MM-dd')                                       AS occur_date
            FROM {dws}.{dws_sas_trd_client_asset_jour_inf_di} aj
            LEFT JOIN tmp_exchange_rate er
            ON SUBSTR(aj.occur_time, 1, 10) = er.balance_log_date 
            AND aj.money_type = er.origin_currency 
            AND er.dest_currency = 'USD'
            WHERE ds = '{date}';
        """

        # 用户当日资产净值数据
        tmp_asset_inf = f"""
            SELECT ai.member_id
                 , SUM(`if`(ai.money_type = 'USD', nvl(ai.current_net_balance,0), nvl(ai.current_net_balance,0) * er1.rate))  AS current_net_balance_usd
                 , SUM(`if`(ai.money_type = 'SAR', nvl(ai.current_net_balance,0), nvl(ai.current_net_balance,0) * er2.rate))  AS current_net_balance_sar
            FROM {dws}.{dws_sas_ast_client_asset_inf_di} ai
            LEFT JOIN tmp_exchange_rate er1
            ON ai.init_date = er1.balance_log_date 
            AND ai.money_type = er1.origin_currency 
            AND er1.dest_currency = 'USD'
            LEFT JOIN tmp_exchange_rate er2
            ON ai.init_date = er2.balance_log_date 
            AND ai.money_type = er2.origin_currency 
            AND er2.dest_currency = 'SAR'
            WHERE ai.ds = '{date}'
            GROUP BY ai.member_id;
        """

        tmp_loss_detail = f"""
            select
                t1.member_id,
                t1.client_id,
                t1.account_owner_id,
                t1.assets_in_date,
                t2.current_net_balance_sar,
                t3.day_asset_out_balance_usd,
                t3.month_asset_out_balance_usd,
                case when t1.assets_in_date = '{date}' then 1 else 0 end AS is_first_asset_out,
                case when t3.day_asset_out_balance_usd > 0 and t2.current_net_balance_sar < 10 then 1 else 0 end AS is_day_loss,
                case when t3.month_asset_out_balance_usd > 0 and t2.current_net_balance_sar < 10 then 1 else 0 end AS is_month_loss,
                case when t1.assets_in_date = '{date}' and t3.day_asset_out_balance_usd > 0 and t2.current_net_balance_sar < 10 then 1 else 0 end AS is_add_day_loss,
                case when t1.assets_in_date >= concat(substr('{date}',1,7),'-01') and t1.assets_in_date <= '{date}' and t3.month_asset_out_balance_usd > 0 and t2.current_net_balance_sar < 10 then 1 else 0 end AS is_add_month_loss
            from {dws}.{dws_sas_pub_user_first_data_df} t1
            left join (
                select
                    member_id,
                    current_net_balance_sar
                from tmp_asset_inf
            ) t2
            on t1.member_id = t2.member_id
            left join (
                select
                    member_id,
                    sum(case when occur_date = '{date}' then nvl(balance,0) else 0 end) AS day_asset_out_balance_usd,
                    sum(case when occur_date >= concat(substr('{date}',1,7),'-01') and occur_date <= '{date}' then nvl(balance,0) else 0 end) AS month_asset_out_balance_usd
                from tmp_asset_jour
                where business_type in (2,4)
                group by member_id
            ) t3
            on t1.member_id = t3.member_id
        """

        insert_sql = f"""
        insert overwrite table {ads}.{ads_sa_data_client_huoke_loss_di} partition(ds)
        select
            '{date}' as init_date,
            sum(is_day_loss) as day_loss_cnt,
            sum(case when is_day_loss =  1 then day_asset_out_balance_usd else 0 end) as day_loss_amount,
            sum(is_month_loss) as month_loss_cnt,
            sum(case when is_month_loss =  1 then month_asset_out_balance_usd else 0 end) as month_loss_amount,
            sum(is_add_day_loss) as add_day_loss_cnt,
            sum(case when is_add_day_loss =  1 then day_asset_out_balance_usd else 0 end) as add_day_loss_amount,
            sum(is_add_month_loss) as add_month_loss_cnt,
            sum(case when is_add_month_loss =  1 then month_asset_out_balance_usd else 0 end) as add_month_loss_amount,
            CURRENT_TIMESTAMP()                              as created_time,
            CURRENT_TIMESTAMP()                              as updated_time,
            '{date}'                                         as ds
        from tmp_loss_detail
        """

        return tmp_exchange_rate, tmp_asset_jour, tmp_asset_inf, tmp_loss_detail, insert_sql

    ####==========================================================================Code===========================================================================================####

    tmp_exchange_rate, tmp_asset_jour, tmp_asset_inf, tmp_loss_detail, insert_sql = sql(execution_date)
    # Create temporary view
    spark.sql(tmp_exchange_rate).createOrReplaceTempView("tmp_exchange_rate")
    spark.sql(tmp_asset_jour).createOrReplaceTempView("tmp_asset_jour")
    spark.sql(tmp_asset_inf).createOrReplaceTempView("tmp_asset_inf")
    spark.sql(tmp_loss_detail).createOrReplaceTempView("tmp_loss_detail")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

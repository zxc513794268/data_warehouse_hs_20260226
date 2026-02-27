#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_email_business_situation_data_mi.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm经营月报表
# Parameter Description : 
# Execution Frequency   ：MONTHLY
# Author                : junpeng.quan
# Create Date           : 2024-02-28
# Data Source           :
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_email_business_situation_data_mi").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter =====================================================================================####

    # defined variable
    execution_date = str(sys.argv[1])

    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    ads_sa_email_business_situation_data_mi = 'ads_sa_email_business_situation_data_mi'
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di'
    dws_sas_ast_client_asset_inf_di = 'dws_sas_ast_client_asset_inf_di'
    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

    ####================================================================================================================

    def sql(month, mfrom, mto):
        # 汇率数据
        tmp_exchange_rate = f"""
        SELECT balance_log_date
             , dest_currency
             , origin_currency
             , rate
        FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
        WHERE balance_log_date <= '{mto}'
          AND data_status = 1
          AND exchange_rate_type = 2
          AND calculate_method = 0;
        """

        ## 出入资数据
        tmp_asset_jour = f"""
        SELECT aj.member_id
             , aj.business_type
             , `if`(aj.money_type = 'USD', aj.actual_balance, aj.actual_balance * er.rate) AS balance
             , DATE_FORMAT(occur_time, 'yyyy-MM')                                          AS occur_mon
        FROM {dws}.{dws_sas_trd_client_asset_jour_inf_di} aj
        LEFT JOIN tmp_exchange_rate er
        ON SUBSTR(aj.occur_time, 1, 10) = er.balance_log_date AND aj.money_type = er.origin_currency AND er.dest_currency = 'USD'
        WHERE ds = '{mto}';
        """

        # 用户当日资产净值数据
        tmp_asset_inf = f"""
        SELECT ai.member_id
             , SUM(`if`(ai.money_type = 'USD', ai.current_net_balance,
                        ai.current_net_balance * er1.rate))                                                AS current_net_balance_usd
             , SUM(`if`(ai.money_type = 'SAR', ai.current_net_balance, ai.current_net_balance *
                                                                       er2.rate))                          AS current_net_balance_sar
        FROM {dws}.{dws_sas_ast_client_asset_inf_di} ai
        LEFT JOIN tmp_exchange_rate er1
        ON ai.init_date = er1.balance_log_date AND ai.money_type = er1.origin_currency AND er1.dest_currency = 'USD'
        LEFT JOIN tmp_exchange_rate er2
        ON ai.init_date = er2.balance_log_date AND ai.money_type = er2.origin_currency AND er2.dest_currency = 'SAR'
        WHERE ai.ds = '{mto}'
        GROUP BY ai.member_id;
        """

        insert_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{ads_sa_email_business_situation_data_mi} PARTITION(ds)
        SELECT  '{month}'                                                    AS init_mon
               ,coalesce(ufd.cur_reg_pnum,0)                                 AS cur_reg_pnum
               ,coalesce(ufd.cur_open_pnum,0)                                AS cur_open_pnum
               ,coalesce(ufd.cur_first_asset_in_pnum,0)                      AS cur_first_asset_in_pnum
               ,coalesce(ufd.cur_first_asset_in_balance,0)            AS cur_first_asset_in_balance
               ,coalesce(caj.cur_asset_in_pnum,0)                            AS cur_asset_in_pnum
               ,coalesce(caj.cur_asset_in_balance,0)                  AS cur_asset_in_balance
               ,coalesce(ufd.total_reg_pnum,0)                               AS total_reg_pnum
               ,coalesce(ufd.total_open_pnum,0)                              AS total_open_pnum
               ,coalesce(ufd.total_asset_in_pnum,0)                          AS total_asset_in_pnum
               ,coalesce(caj.total_asset_in_balance,0)                AS total_asset_in_balance
               ,coalesce(caob.chrun_asset_out_pnum,0)                        AS chrun_asset_out_pnum
               ,coalesce(caob.churn_asset_out_balance,0)              AS churn_asset_out_balance
               ,coalesce(ufd.total_asset_out_pnum,0)                         AS total_asset_out_pnum
               ,coalesce(caj.total_asset_out_balance,0)               AS total_asset_out_balance
               ,coalesce(aci.effect_asset_pnum,0)                            AS effect_asset_pnum
               ,coalesce(aci.effect_asset_balance,0)                  AS effect_asset_balance
               ,'system'                                                     AS created_by
               ,'system'                                                     AS updated_by
               ,current_timestamp()                                          AS created_time
               ,current_timestamp()                                          AS updated_time
               ,null                                                         AS total_income_settle
               ,'{month}'                                                    AS ds
        FROM
        ( -- 用户首次行为 
            SELECT  count_if(reg_date BETWEEN '{mfrom}' AND '{mto}')                          AS cur_reg_pnum
                   ,count_if(open_date BETWEEN '{mfrom}' AND '{mto}')                         AS cur_open_pnum
                   ,count_if(assets_in_date BETWEEN '{mfrom}' AND '{mto}')                    AS cur_first_asset_in_pnum
                   ,SUM(if(assets_in_date BETWEEN '{mfrom}' AND '{mto}',assets_in_balance * er.rate,0)) AS cur_first_asset_in_balance
                   ,SUM(if(assets_in_date <= '{mto}',assets_in_balance * er.rate,0))                    AS total_first_asset_in_balance
                   ,count_if(reg_date <= '{mto}')                                             AS total_reg_pnum
                   ,count_if(open_date <= '{mto}')                                            AS total_open_pnum
                   ,count_if(assets_in_date <= '{mto}')                                       AS total_asset_in_pnum
                   ,count_if(assets_out_date <= '{mto}')                                      AS total_asset_out_pnum
            FROM {dws}.{dws_sas_pub_user_first_data_df} f
            LEFT JOIN tmp_exchange_rate er
            ON f.assets_in_date = er.balance_log_date AND er.origin_currency = 'SAR' AND er.dest_currency = 'USD'
        ) ufd
        LEFT JOIN
        ( -- 用户资金流转数据 
            SELECT  COUNT(distinct if(business_type IN (1,3) AND occur_mon = '{month}',member_id,null)) AS cur_asset_in_pnum
                   ,SUM(if(business_type IN (1,3) AND occur_mon = '{month}',balance,0))                 AS cur_asset_in_balance
                   ,SUM(if(business_type IN (1,3) AND occur_mon <= '{month}',balance,0))                AS total_asset_in_balance
                   ,SUM(if(business_type IN (2,4) AND occur_mon <= '{month}',balance,0))                AS total_asset_out_balance
            FROM tmp_asset_jour
        ) caj
        ON 1 = 1
        LEFT JOIN
        ( -- 流失客户数据 
            SELECT  COUNT(1)                               AS chrun_asset_out_pnum
                   ,coalesce(SUM(total_asset_out_balance)) AS churn_asset_out_balance
            FROM
            ( -- 当月有出资行为的用户 
                SELECT  member_id
                       ,SUM(balance) AS total_asset_out_balance
                FROM tmp_asset_jour
                WHERE occur_mon = '{month}'
                AND business_type IN (2, 4)
                GROUP BY  member_id
            ) aj
            INNER JOIN
            ( -- 用户当月期末资产 < 10SAR的用户 
                SELECT  member_id
                FROM tmp_asset_inf
                WHERE current_net_balance_sar < 10
                GROUP BY  member_id
            ) cai
            ON aj.member_id = cai.member_id
        ) caob
        ON 1 = 1
        LEFT JOIN
        ( -- 有效客户数据 
            SELECT  COUNT(distinct member_id)            AS effect_asset_pnum
                   ,coalesce(SUM(current_net_balance_usd),0) AS effect_asset_balance
            FROM tmp_asset_inf
            WHERE current_net_balance_sar > 10
        ) aci
        ON 1 = 1;
        """

        return tmp_exchange_rate, tmp_asset_jour, tmp_asset_inf, insert_sql

    ####==========================================================================Code===========================================================================================####

    month = execution_date[0:7]
    mfrom = execution_date[0:7] + "-01"
    mto = execution_date

    print("month:" + month + "\tmfrom:" + mfrom + "\tmto:" + mto)

    tmp_exchange_rate, tmp_asset_jour, tmp_asset_inf, insert_sql = sql(month, mfrom, mto)

    # Create temporary view
    spark.sql(tmp_exchange_rate).createOrReplaceTempView("tmp_exchange_rate")
    spark.sql(tmp_asset_jour).createOrReplaceTempView("tmp_asset_jour")
    spark.sql(tmp_asset_inf).createOrReplaceTempView("tmp_asset_inf")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

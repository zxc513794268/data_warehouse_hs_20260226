#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_month_transcation_summary_di.py
# Program Version       : V1.00
# Function Description  : ads_report_script
# Business Description  : NO.022 report for account&broker month data
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-02-22
# Data Source           : ads_sa_bss_report_daily_transcation_summary_v2_di
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_month_transcation_summary_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    ads = 'sahm_ads'
    dim = "sahm_dim"

    target_table = "ads_sa_bss_report_month_transcation_summary_di"
    source_table = "ads_sa_bss_report_daily_transcation_summary_v2_di"
    dim_sa_pub_trade_date_df = "dim_sa_pub_trade_date_df"
    # 获取自定义参数
    start_date = str(sys.argv[1])
    #获取沙股上一个交易日日期
    last_trade_date =spark.sql(f"""
        select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{start_date}'
        and sa_trade_status <> '0'
        """).select("last_trade_date").rdd.max()[0]
    for execution_date in (start_date,last_trade_date):
####===================================================================Parameter==========================================================================================####

        insert_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
        select
            '{execution_date}' as init_date
            ,init_month     -- 取营业日月份
            ,market
            ,stock_type
            ,money_type
            ,client_type
            ,broker
            ,entrust_bs
            ,gross_amount
            ,net_interest_accrued
            ,broker_commission
            ,fare0
            ,fare1
            ,fare2
            ,fare3
            ,fare4
            ,fare5
            ,fare6
            ,fare7
            ,fare8
            ,fare9
            ,farex
            ,farey
            ,net_amount
            ,ae_rebate
            ,waved_charge
            ,net_income
            ,trade_num
            ,'system'             AS created_by
            ,'system'             AS updated_by
            ,current_timestamp
            ,current_timestamp
            ,'{execution_date}'   AS ds
        from (
            select
                init_month
                ,market
                ,stock_type
                ,money_type
                ,if(client_type = "C","Cash","Margin")	     as client_type
                ,if(broker = "HKEX","CCASS",broker)			 as broker
                ,entrust_bs
                ,SUM(gross_amount)                            AS gross_amount
                ,SUM(broker_commission)                       AS broker_commission
                ,SUM(ae_rebate)                               AS ae_rebate
                ,SUM(waved_charge)                            AS waved_charge
                ,SUM(net_income)                              AS net_income
                ,SUM(net_interest_accrued)                    AS net_interest_accrued
                ,SUM(fare0)                                   AS fare0
                ,SUM(fare1)                                   AS fare1
                ,SUM(fare2)                                   AS fare2
                ,SUM(fare3)                                   AS fare3
                ,SUM(fare4)                                   AS fare4
                ,SUM(fare5)                                   AS fare5
                ,SUM(fare6)                                   AS fare6
                ,SUM(fare7)                                   AS fare7
                ,SUM(fare8)                                   AS fare8
                ,SUM(fare9)                                   AS fare9
                ,SUM(farex)                                   AS farex
                ,SUM(farey)                                   AS farey
                ,sum(trade_num)                               AS trade_num
                ,SUM(net_amount)                              AS net_amount
            from {ads}.{source_table}
            where ds='{execution_date}'
            and market = 'K'
            and client_type in ("C","M")
            and broker in ("HKEX","PHILLIP")
            GROUP BY init_month,market,stock_type,money_type,client_type,broker,entrust_bs
            union all
            select
                init_month
                ,market
                ,stock_type
                ,money_type
                ,if(client_type = "C","Cash","Margin")	     as client_type
                ,"TOTAL"                                     as broker
                ,entrust_bs
                ,SUM(gross_amount)                            AS gross_amount
                ,SUM(broker_commission)                       AS broker_commission
                ,SUM(ae_rebate)                               AS ae_rebate
                ,SUM(waved_charge)                            AS waved_charge
                ,SUM(net_income)                              AS net_income
                ,SUM(net_interest_accrued)                    AS net_interest_accrued
                ,SUM(fare0)                                   AS fare0
                ,SUM(fare1)                                   AS fare1
                ,SUM(fare2)                                   AS fare2
                ,SUM(fare3)                                   AS fare3
                ,SUM(fare4)                                   AS fare4
                ,SUM(fare5)                                   AS fare5
                ,SUM(fare6)                                   AS fare6
                ,SUM(fare7)                                   AS fare7
                ,SUM(fare8)                                   AS fare8
                ,SUM(fare9)                                   AS fare9
                ,SUM(farex)                                   AS farex
                ,SUM(farey)                                   AS farey
                ,sum(trade_num)                               AS trade_num
                ,SUM(net_amount)                              AS net_amount
            from {ads}.{source_table}
            where market = 'K'
            and client_type in ("C","M")
            and ds='{execution_date}'
            GROUP BY init_month,market,stock_type,money_type,client_type,entrust_bs
            union all
            select
                init_month
                ,market
                ,stock_type
                ,money_type
                ,"ALL"	                                      as client_type
                ,"TOTAL"	                                  as broker
                ,entrust_bs
                ,SUM(gross_amount)                            AS gross_amount
                ,SUM(broker_commission)                       AS broker_commission
                ,SUM(ae_rebate)                               AS ae_rebate
                ,SUM(waved_charge)                            AS waved_charge
                ,SUM(net_income)                              AS net_income
                ,SUM(net_interest_accrued)                    AS net_interest_accrued
                ,SUM(fare0)                                   AS fare0
                ,SUM(fare1)                                   AS fare1
                ,SUM(fare2)                                   AS fare2
                ,SUM(fare3)                                   AS fare3
                ,SUM(fare4)                                   AS fare4
                ,SUM(fare5)                                   AS fare5
                ,SUM(fare6)                                   AS fare6
                ,SUM(fare7)                                   AS fare7
                ,SUM(fare8)                                   AS fare8
                ,SUM(fare9)                                   AS fare9
                ,SUM(farex)                                   AS farex
                ,SUM(farey)                                   AS farey
                ,sum(trade_num)                               AS trade_num
                ,SUM(net_amount)                              AS net_amount
            from {ads}.{source_table}
            where ds='{execution_date}'
            and market = 'K'
            GROUP BY init_month,market,stock_type,money_type,entrust_bs
        ) t
        """
####=========================================================================Code======================================================================================================####

        #Create temporary view
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")

        #Load  data
        spark.sql(insert_sql)


if __name__ == '__main__':
    main()
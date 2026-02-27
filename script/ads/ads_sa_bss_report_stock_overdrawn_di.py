#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_stock_overdrawn_di.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 报表-20号
# Parameter Description :
# Execution Frequency   ：day
# Author                : phil
# Create Date           : 2023/3/14
# Data Source           : dws_sas_ast_client_stock_inf_di,dws_sas_pty_account_base_info_di,dwd_sas_agt_settle_margin_ratio_di
# Log                   :
# **************************************************************************************************

import sys

from pyspark.sql import SparkSession
import datetime


def main():
    spark = SparkSession.builder.appName("ads_sa_bss_report_stock_overdrawn_di").enableHiveSupport().getOrCreate()

    # 获取传入参数
    execution_date = str(sys.argv[1])
    pre_execution_date = (datetime.datetime.strptime(execution_date, "%Y-%m-%d") - datetime.timedelta(days=1)).strftime(
        "%Y-%m-%d")
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    ads = "sahm_ads"
    target_table = "ads_sa_bss_report_stock_overdrawn_di"
    dws_sas_ast_client_stock_inf_di = "dws_sas_ast_client_stock_inf_di"
    dws_sas_pty_account_base_info_di = "dws_sas_pty_account_base_info_di"
    dwd_sas_agt_settle_margin_ratio_di = "dwd_sas_agt_settle_margin_ratio_di"

    all_holding = f"""
    SELECT  
           stock_inf.stock_account as fund_account
           ,stock_inf.client_id
           ,stock_inf.stock_code
           ,stock_inf.stock_name_en   
           ,stock_inf.stock_type_en                                                            
           ,stock_inf.money_type                                                                            
           ,stock_inf.current_quantity
           ,stock_inf.other_freeze_balance_share
           ,stock_inf.law_freeze_balance_share
           ,stock_inf.inflated_share
           ,stock_inf.holding_balance_share
           ,stock_inf.settle_t1_share
           ,stock_inf.settle_t2_share
           ,0 as settle_tn_share
           ,stock_inf.last_price
           ,case
                when stock_inf.last_trade_date is null and pre_target.last_tran_date is not null then pre_target.last_tran_date
                when stock_inf.last_trade_date is not null and pre_target.last_tran_date is null then stock_inf.last_trade_date
                when stock_inf.last_trade_date is null and pre_target.last_tran_date is null then null
                when stock_inf.last_trade_date < pre_target.last_tran_date then pre_target.last_tran_date
                when stock_inf.last_trade_date > pre_target.last_tran_date then stock_inf.last_trade_date
                else stock_inf.last_trade_date
            end as last_trade_date
           ,stock_inf.account_owner_id
           ,stock_inf.exchange_type
           ,stock_inf.position_status
           ,base_info.account_limit_flag
           ,base_info.money_account_category
           ,base_info.english_name
           ,base_info.owner_status
           ,margin_ratio.short_switch
    FROM (select * from {dws}.{dws_sas_ast_client_stock_inf_di} where ds='{execution_date}') stock_inf
    left join {dws}.{dws_sas_pty_account_base_info_di}  base_info  on  stock_inf.stock_account=base_info.fund_account and stock_inf.ds=base_info.ds
    left join (select stock_code,exchange_type,max(short_switch) short_switch from {dwd}.{dwd_sas_agt_settle_margin_ratio_di} where ds='{execution_date}' group by stock_code,exchange_type)  margin_ratio on stock_inf.stock_code=margin_ratio.stock_code and margin_ratio.exchange_type=stock_inf.exchange_type
    left join (select fund_account,stock_code,last_tran_date from {ads}.{target_table} where ds = '{pre_execution_date}') pre_target on stock_inf.stock_account = pre_target.fund_account and stock_inf.stock_code = pre_target.stock_code
            """

    inser_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
    SELECT  '{execution_date}'                                             AS init_date
           ,client_id
           ,fund_account
           ,account_owner_id
           ,english_name
           ,stock_type_en
           ,CASE WHEN money_account_category = 1 THEN 'C'
                 WHEN money_account_category = 2 THEN 'M'
                 WHEN money_account_category = 3 THEN 'Comp'  ELSE null END AS client_type
           ,exchange_type                                                     AS market
           ,money_type
           ,owner_status                                         AS account_status
           ,stock_code
           ,stock_name_en
           ,(current_quantity - other_freeze_balance_share - law_freeze_balance_share + inflated_share)   AS net_qty_on_hand
           ,settle_t1_share
           ,settle_t2_share
           ,settle_tn_share
           ,holding_balance_share                                        AS quantity_on_hand
           ,last_trade_date                                              AS last_tran_date
           ,coalesce(last_price, 0)                                      AS closing_price
           ,coalesce(holding_balance_share * last_price,0)             AS net_qty_market_value
           ,if(short_switch = 1,'Y','N')                                 AS short_sell_status
           ,current_timestamp
           ,current_timestamp
           ,'system'
           ,'system'
           ,'{execution_date}'                                                   AS ds
    FROM all_holding 
    where (((current_quantity - other_freeze_balance_share - law_freeze_balance_share + inflated_share < 0) and position_status = 1) 
               or ((current_quantity - other_freeze_balance_share - law_freeze_balance_share + inflated_share > 0) and position_status = 2)
               or (current_quantity<0 and money_account_category in (1,3) ) 
               or (current_quantity<0 and account_limit_flag=64 and stock_type_en <> 'OPTION')
               or (current_quantity<0 and (short_switch = 0 or short_switch is null) and stock_type_en <> 'OPTION')
        )
    """

    spark.sql(f"alter table sahm_ads.ads_sa_bss_report_stock_overdrawn_di drop if exists partition (ds = '{execution_date}')")
    spark.sql(all_holding).createOrReplaceTempView("all_holding")

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(inser_sql)


if __name__ == '__main__':
    main()

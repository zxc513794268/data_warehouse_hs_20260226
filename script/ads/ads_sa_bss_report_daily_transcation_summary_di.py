#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_daily_transcation_summary_di.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 沙特报表-10号
# Parameter Description :
# Execution Frequency   ：day
# Author                : byron.wu
# Create Date           : 2023/3/14
# Data Source           : "dws_sas_trd_client_trade_success_detail_di", "dwd_sas_trd_hkex_trade_record_file_di", "dwd_sas_trd_us_trade_record_file_di", "dwd_sas_acc_base_money_account_di", "dwd_sas_pty_account_owner_di"
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession
def main():
####===================================================================Environment========================================================================================####

    spark = SparkSession.builder.appName("ads_sa_bss_report_daily_transcation_summary_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####

    start_date = str(sys.argv[1])
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    ads = "sahm_ads"
    dim = "sahm_dim"

    target_table = "ads_sa_bss_report_daily_transcation_summary_di"
    dws_sas_trd_client_trade_success_detail_di = "dws_sas_trd_client_trade_success_detail_di"
    dwd_sas_trd_hkex_trade_record_file_di = "dwd_sas_trd_hkex_trade_record_file_di"
    dwd_sas_trd_us_trade_record_file_di = "dwd_sas_trd_us_trade_record_file_di"
    dws_sas_pty_account_base_info_di = "dws_sas_pty_account_base_info_di"
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'
    #获取沙股上一个交易日日期
    last_trade_date =spark.sql(f"""
        select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{start_date}'
        and sa_trade_status <> '0'
        """).select("last_trade_date").rdd.max()[0]
    for execution_date in (start_date,last_trade_date):
####===================================================================SQL==========================================================================================####

        insert_sql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
        SELECT  '{execution_date}'                                                                     AS init_date
               ,cast(date_format(t.trade_date, 'yyyyMMdd') as int)                                     AS trade_date
               ,cast(date_format(t.settlement_date, 'yyyyMMdd') as int)                                AS settlement_date
               ,t.exchange_type                                                                        AS market
               ,CASE WHEN length(t.stock_code) = 21 THEN 'OPTION'  ELSE 'STOCK' END                    AS stock_type
               ,t.money_type
               ,c.account_owner_status                                                                 AS account_status
               ,CASE WHEN c.money_account_category = 1 THEN 'C'
                     WHEN c.money_account_category = 2 THEN 'M'
                     WHEN c.money_account_category = 3 THEN 'Comp'  ELSE null END                      AS client_type
               ,t.entrust_bs
               ,CASE WHEN t.exchange_type = 'P' and coalesce(stock_inf.is_va_etf,0)=0 
                     and coalesce(stock_inf.is_index_option,0)=0 THEN 'VCL'
                     WHEN t.trade_platform = 1  THEN 'HKEX'
                     WHEN t.trade_platform = 2  THEN 'PHILLIP'
                     WHEN t.trade_platform = 5 THEN 'IB'
                     WHEN t.trade_platform = 6 THEN 'VT'
                     WHEN t.trade_platform = 7 THEN 'LEK'
                     WHEN t.trade_platform = 8 THEN 'ZV'
                     WHEN t.trade_platform = 9 THEN 'DMA'
                     WHEN t.trade_platform = 10 THEN 'BOOM'
                     WHEN t.trade_platform = 11 THEN 'VOLANT'
                     WHEN t.trade_platform = 12 THEN 'TDWUL'    
                     WHEN t.trade_platform = 13 THEN 'SUCCESSION'
                     WHEN t.trade_platform = 14 THEN 'CS'
                     WHEN t.trade_platform = 15 THEN 'VELOX'
                     WHEN t.trade_platform = 16 THEN 'VCS'
                     ELSE null END                                                                 AS broker   -- 美股调整为只有一个上手VCL
               ,coalesce(SUM(t.gloss_amount) ,0)                                                   AS gross_amount
               ,coalesce(SUM(if(t.entrust_bs = 'B',t.ibond_interest * - 1 ,t.ibond_interest)),0)   AS accrued_interest
               ,coalesce(SUM(t.fare0),0)                                                           AS fare0
               ,coalesce(SUM(t.fare1),0)                                                           AS fare1
               ,coalesce(SUM(t.fare2),0)                                                           AS fare2
               ,coalesce(SUM(t.fare3),0)                                                           AS fare3
               ,coalesce(SUM(t.fare4),0)                                                           AS fare4
               ,coalesce(SUM(t.fare5),0)                                                           AS fare5
               ,coalesce(SUM(t.fare6),0)                                                           AS fare6
               ,coalesce(SUM(t.fare7),0)                                                           AS fare7
               ,coalesce(SUM(t.fare8),0)                                                           AS fare8
               ,coalesce(SUM(t.fare9),0)                                                           AS fare9
               ,coalesce(SUM(t.farex),0)                                                           AS farex
               ,coalesce(SUM(t.farey),0)                                                           AS farey
               ,coalesce(SUM(t.settle_amount),0)                                                   AS net_amount
               ,coalesce(SUM(t.gross_buy),0)                                                       AS gross_buy
               ,coalesce(SUM(t.gross_sell),0)                                                      AS gross_sell
               ,coalesce(SUM(if(t.entrust_bs = 'B' AND t.fare1 = 0,t.gloss_amount,0)),0)           AS bought
               ,coalesce(SUM(if(t.entrust_bs = 'S' AND t.fare1 = 0,t.gloss_amount,0)),0)           AS sold
               ,t.source_table                                                                     AS source_table
               ,current_timestamp
               ,current_timestamp
               ,'system'
               ,'system'
               ,coalesce(stock_inf.is_va_etf,0)                                                    AS is_va_etf
               ,coalesce(stock_inf.is_index_option,0)                                              AS is_index_option
               ,'{execution_date}'                                                                 AS ds
        FROM
        (
            SELECT  balance as gloss_amount
                   ,ibond_interest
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
                   ,clear_balance as settle_amount
                   ,account_owner_id
                   ,trade_platform
                   ,exchange_type
                   ,stock_code
                   ,money_type
                   ,CASE WHEN entrust_bs IN (1,3) THEN 'B'
                         WHEN entrust_bs IN (2,4) THEN 'S'  ELSE null END AS entrust_bs
                   ,trade_date
                   ,date_back_fund                                          AS settlement_date
                   ,null                                                    AS gross_buy
                   ,null                                                    AS gross_sell
                   ,fund_account
                   ,'trade_success_detail'                                  AS source_table
            FROM  {dws}.{dws_sas_trd_client_trade_success_detail_di}
            WHERE ds = '{execution_date}' and status in (1,5)
            UNION ALL
            SELECT  null                                                 AS gloss_amount
                   ,null                                                 AS ibond_interest
                   ,null                                                 AS fare0
                   ,null                                                 AS fare1
                   ,null                                                 AS fare2
                   ,null                                                 AS fare3
                   ,null                                                 AS fare4
                   ,null                                                 AS fare5
                   ,null                                                 AS fare6
                   ,null                                                 AS fare7
                   ,null                                                 AS fare8
                   ,null                                                 AS fare9
                   ,null                                                 AS farex
                   ,null                                                 AS farey
                   ,null                                                 AS settle_amount
                   ,null                                                 AS account_owner_id
                   ,trade_platform
                   ,exchange_type
                   ,stock_code
                   ,currency_code                                        AS money_type
                   ,bs_indicator                                         AS entrust_bs
                   ,trade_date
                   ,null                                                 AS settlement_date
                   ,SUM(if(bs_indicator = 'B',quantity * price,0))       AS gross_buy
                   ,SUM(if(bs_indicator = 'S',quantity * price,0))       AS gross_sell
                   ,null                                                 AS fund_account
                   ,'hkex_trade_record_file'                             AS source_table
            FROM {dwd}.{dwd_sas_trd_hkex_trade_record_file_di} -- 港股交易所文件
            WHERE ds = '{execution_date}'
            GROUP BY  trade_platform
                     ,exchange_type
                     ,stock_code
                     ,currency_code
                     ,bs_indicator
                     ,trade_date
            UNION ALL
            SELECT  null                                                    AS gloss_amount
                   ,null                                                    AS ibond_interest
                   ,null                                                    AS fare0
                   ,null                                                    AS fare1
                   ,null                                                    AS fare2
                   ,null                                                    AS fare3
                   ,null                                                    AS fare4
                   ,null                                                    AS fare5
                   ,null                                                    AS fare6
                   ,null                                                    AS fare7
                   ,null                                                    AS fare8
                   ,null                                                    AS fare9
                   ,null                                                    AS farex
                   ,null                                                    AS farex
                   ,null                                                    AS settle_amount
                   ,null                                                    AS account_owner_id
                   ,trade_platform
                   ,'P'                                                     AS exchange_type
                   ,stock_code
                   ,currency                                                AS money_type
                   ,substr(bs_indicator,1,1)                                AS entrust_bs
                   ,trade_date
                   ,null                                                    AS settlement_date
                   ,SUM(if(bs_indicator = 'BUY',quantity * trade_price,0))  AS gross_buy
                   ,SUM(if(bs_indicator = 'SELL',quantity * trade_price,0)) AS gross_sell
                   ,null                                                    AS fund_account
                   ,'us_trade_record_file'                                  AS source_table
            FROM {dwd}.{dwd_sas_trd_us_trade_record_file_di} -- 美股交易所文件数据
            WHERE ds = '{execution_date}'
            GROUP BY  stock_code
                     ,currency
                     ,bs_indicator
                     ,trade_date
                     ,trade_platform
        ) t
        LEFT JOIN
        (
            SELECT  fund_account
                   ,money_account_category
                   ,owner_status as account_owner_status
            FROM {dws}.{dws_sas_pty_account_base_info_di}
            WHERE ds = '{execution_date}'
        ) c
        ON t.fund_account = c.fund_account
        LEFT JOIN
        (
            SELECT distinct ds,stock_code,is_va_etf,case when product_type=2 then 1 else 0 end as is_index_option
            from {dim}.{dim_sa_pub_stock_basic_inf_df} 
            WHERE ds = '{execution_date}'
        ) stock_inf
        on t.stock_code=stock_inf.stock_code
        WHERE ((t.exchange_type = 'K' and t.trade_platform in (1, 2)) or t.exchange_type = 'P'  or (t.exchange_type = 'SA' and t.trade_platform = 12))
        GROUP BY  t.trade_date
                 ,t.settlement_date
                 ,t.exchange_type
                 ,CASE WHEN length(t.stock_code) = 21 THEN 'OPTION'  ELSE 'STOCK' END
                 ,t.money_type
                 ,c.account_owner_status
                 ,c.money_account_category
                 ,t.entrust_bs
                 ,t.trade_platform
                 ,t.source_table
                 ,coalesce(stock_inf.is_va_etf,0)
                 ,coalesce(stock_inf.is_index_option,0)
        """
####=========================================================================Code======================================================================================================####
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(insert_sql)


if __name__ == '__main__':
    main()
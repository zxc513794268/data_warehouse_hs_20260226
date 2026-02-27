#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_stock_holding_risk_di.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 102&105号报表
# Parameter Description :
# Execution Frequency   ：day
# Author                : junpeng.quan
# Create Date           : 2023/11/10
# Data Source           : "dim_sa_pub_settle_exchange_rate_df","dws_sas_ast_client_stock_inf_di","dws_sas_ast_client_fund_inf_di","dws_sas_pty_user_info_df", "dim_sa_pub_stock_basic_inf_df", "dws_sas_pty_account_base_info_di"
# Log                   :
# **************************************************************************************************


from pyspark.sql import SparkSession
import sys


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_stock_holding_risk_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    execution_date = sys.argv[1]
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    dim = "sahm_dim"
    ads = "sahm_ads"
    ads_sa_bss_report_stock_holding_risk_di = "ads_sa_bss_report_stock_holding_risk_di"
    dim_sa_pub_settle_exchange_rate_df = "dim_sa_pub_settle_exchange_rate_df"
    dws_sas_ast_client_stock_inf_di = "dws_sas_ast_client_stock_inf_di"
    dws_sas_ast_client_fund_inf_di = "dws_sas_ast_client_fund_inf_di"
    dws_sas_pty_user_info_df = "dws_sas_pty_user_info_df"
    dws_sas_pty_account_base_info_di = "dws_sas_pty_account_base_info_di"
    dim_sa_pub_stock_basic_inf_df = "dim_sa_pub_stock_basic_inf_df"

    ####=========================================================================SQL====================================================================================================####

    # 汇率
    settle_exchange_rate = f"""
    SELECT  origin_currency
           ,dest_currency
           ,rate
    FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE balance_log_date = '{execution_date}'
    AND data_status = 1
    AND exchange_rate_type = 2
    AND dest_currency = 'SAR'
    AND calculate_method = 0
    UNION ALL 
    SELECT  'SAR' AS origin_currency
           ,'SAR' AS dest_currency
           ,1     AS rate;
    """

    # 用户持仓数据
    client_stock_info = f"""
    SELECT  s.account_owner_id                                                                                   AS client_id
	       ,s.fund_account
	       ,u.client_type
	       ,abi.english_name                                                                                     AS client_name
	       ,u.adviser_account                                                                                    AS ae_code
	       ,s.stock_code
	       ,s.stock_name_en                                                                                      AS stock_name
	       ,s.money_type                                                                                         AS currency
	       ,s.current_quantity                                                                                   AS quantity
	       ,' '                                                                                                  AS industry
	       ,s.last_price * coalesce(b.stock_amount, 0)                                                           AS market_capitalization
	       ,s.last_price                                                                                         AS closing_price
	       ,s.market_value                                                                                       AS stock_market_value_local
	       ,s.init_margin_ratio                                                                                  AS margin_ratio
	       ,if(s.stock_type = 'stock' AND s.current_quantity > 0, s.margin_value, 0)                             AS marginable_value_local
	       ,f.current_balance
	       ,s.stock_type
	       ,if(s.stock_type in ('stock', 'option'), s.margin_init_amount, 0)                                     AS init_margin_amount
	       ,s.exchange_type
	FROM
	( -- 用户持仓 
		SELECT  client_id
		       ,stock_account AS fund_account
		       ,stock_code
		       ,stock_name_en
		       ,money_type
		       ,current_quantity
		       ,last_price
		       ,market_value
		       ,CASE WHEN stock_type = round(pow(2,0)) THEN 'stock'
                     WHEN stock_type = round(pow(2,1)) THEN 'stock'
                     WHEN stock_type = round(pow(2,2)) THEN 'stock'
                     WHEN stock_type = round(pow(2,3)) THEN 'non-option derivative'
                     WHEN stock_type = round(pow(2,4)) THEN 'non-option derivative'
                     WHEN stock_type = round(pow(2,5)) THEN 'stock'
                     WHEN stock_type = round(pow(2,6)) THEN 'stock'
                     WHEN stock_type = round(pow(2,7)) THEN 'stock'
                     WHEN stock_type = round(pow(2,8)) THEN 'non-option derivative'
                     WHEN stock_type = round(pow(2,9)) THEN 'stock'
                     WHEN stock_type = round(pow(2,10)) THEN 'stock'
                     WHEN stock_type = round(pow(2,11)) THEN 'stock'
                     WHEN stock_type = round(pow(2,12)) THEN 'stock'
                     WHEN stock_type = round(pow(2,13)) THEN 'option'
                     WHEN stock_type = round(pow(2,14)) THEN 'non-option derivative'
                     WHEN stock_type = round(pow(2,16)) THEN 'non-option derivative'
                     WHEN stock_type = round(pow(2,17)) THEN 'non-option derivative'
                     WHEN stock_type = round(pow(2,18)) THEN 'stock'
                     WHEN stock_type = round(pow(2,19)) THEN 'stock'
                     WHEN stock_type = round(pow(2,20)) THEN 'stock'
                     WHEN stock_type = round(pow(2,21)) THEN 'stock'
                     WHEN stock_type = round(pow(2,22)) THEN 'stock'
                     WHEN stock_type = round(pow(2,23)) THEN 'stock'
                     WHEN stock_type = round(pow(2,24)) THEN 'non-option derivative'
                     WHEN stock_type = round(pow(2,25)) THEN 'stock'
                     WHEN stock_type = round(pow(2,26)) THEN 'stock'  ELSE 'other' END AS stock_type 
               ,init_margin_ratio
		       ,market_value
		       ,exchange_type
		       ,margin_init_amount
		       ,margin_switch
		       ,account_owner_id
		       ,margin_value
		FROM {dws}.{dws_sas_ast_client_stock_inf_di}
		WHERE ds = '{execution_date}' 
	) s
	LEFT JOIN 
	(
	    SELECT  stock_account
	           ,money_type
	    FROM {dws}.{dws_sas_ast_client_stock_inf_di}
		WHERE ds = '{execution_date}' 
		AND current_quantity < 0
		GROUP BY stock_account
		        ,money_type
	) s1 
	ON s.fund_account = s1.stock_account AND s.money_type = s1.money_type
	INNER JOIN
	( -- 用户钱包余额 
		SELECT  fund_account
		       ,current_balance
		       ,margin_status
		       ,money_type
		FROM {dws}.{dws_sas_ast_client_fund_inf_di}
		WHERE ds = '{execution_date}'
		and margin_mode = 1 -- 是否margin模式
	) f
	ON s.fund_account = f.fund_account AND s.money_type = f.money_type
	LEFT JOIN
	( -- 用户基础信息 
		SELECT  client_id
		       ,client_type
		       ,adviser_account
		       ,member_id
		FROM {dws}.{dws_sas_pty_user_info_df}
		WHERE client_id is not null 
	) u
	ON s.client_id = u.client_id
    LEFT JOIN
    (
        SELECT  exchange_type
               ,stock_code
               ,stock_amount
        FROM {dim}.{dim_sa_pub_stock_basic_inf_df}
        WHERE ds = '{execution_date}'
    ) b
    ON s.exchange_type = b.exchange_type AND s.stock_code = b.stock_code
    LEFT JOIN 
    (
        SELECT  fund_account
               ,english_name
        FROM  {dws}.{dws_sas_pty_account_base_info_di}
        WHERE ds = '{execution_date}'
        GROUP BY  fund_account
                 ,english_name
    ) abi 
    ON s.fund_account = abi.fund_account
	WHERE f.current_balance < 0 or s1.stock_account is not null;
    """

    # 总融资额数据
    client_financing_data = f"""
    SELECT  fund_account
	       ,currency
	       ,abs(least(current_balance - short_init_margin_amount + short_market_value,0)) AS financing_amount
	       ,marginable_value_local_total
	FROM
	(
		SELECT  fund_account
		       ,currency
		       ,current_balance
		       ,SUM(if(quantity < 0 AND stock_type IN ('stock','option'),init_margin_amount,0))       AS short_init_margin_amount
		       ,SUM(if(quantity < 0 AND stock_type IN ('stock','option'),stock_market_value_local,0)) AS short_market_value
		       ,SUM(if(quantity > 0,marginable_value_local,0))                                        AS marginable_value_local_total
		FROM client_stock_info
		GROUP BY  fund_account
		         ,currency
		         ,current_balance
	);
    """

    # 最终数据
    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{ads_sa_bss_report_stock_holding_risk_di} PARTITION(ds)
    SELECT  '{execution_date}'              AS report_date
           ,client_id
           ,fund_account
           ,exchange_type
           ,stock_code
           ,stock_name
           ,stock_type
           ,industry
           ,coalesce(market_capitalization * rate, 0)    AS market_capitalization
           ,coalesce(closing_price, 0)                   AS closing_price
           ,coalesce(currency, 0)                        AS currency 
           ,coalesce(quantity, 0)                        AS quantity
           ,coalesce(stock_market_value_local * rate, 0) AS stock_market_value_sar
           ,coalesce(stock_market_value_local, 0)        AS stock_market_value_local
           ,coalesce(margin_ratio, 0)                    AS margin_ratio
           ,coalesce(marginable_value_local * rate, 0)   AS marginable_value_sar
           ,coalesce(marginable_value_local, 0)          AS marginable_value_local
           ,coalesce(loan_amount_local * rate, 0)        AS loan_amount_sar
           ,coalesce(loan_amount_local, 0)               AS loan_amount_local
           ,'1000'                                       AS ae_code
           ,coalesce(client_name, ' ')                   AS client_name 
           ,'system'                                     AS created_by
           ,'system'                                     AS updated_by
           ,current_timestamp()                          AS created_time
           ,current_timestamp()                          AS updated_time
           ,'{execution_date}'                           AS ds
    FROM
    (
        SELECT  t.client_id
               ,t.fund_account
               ,t.stock_code
               ,t.stock_name
               ,t.industry
               ,t.market_capitalization
               ,t.quantity
               ,t.closing_price
               ,t.currency
               ,t.stock_market_value_local
               ,t.margin_ratio
               ,t.marginable_value_local
               ,CASE WHEN t.stock_type = 'stock' AND t.quantity > 0 THEN t1.financing_amount * t.marginable_value_local / t1.marginable_value_local_total
                     WHEN t.quantity > 0 THEN 0
                     WHEN t.quantity < 0 THEN abs(t.stock_market_value_local)
                     ELSE 0 END AS loan_amount_local
               ,coalesce(r.rate,0)                                                AS rate
               ,exchange_type
               ,stock_type
               ,ae_code
               ,client_name
        FROM client_stock_info t
        LEFT JOIN client_financing_data t1
        ON t.fund_account = t1.fund_account AND t.currency = t1.currency
        LEFT JOIN settle_exchange_rate r
        ON t.currency = r.origin_currency
    );
    """

    ####==========================================================================Code======================================================================================================####

    # Create temporary view
    spark.sql(settle_exchange_rate).createOrReplaceTempView("settle_exchange_rate")
    spark.sql(client_stock_info).createOrReplaceTempView("client_stock_info")
    spark.sql(client_financing_data).createOrReplaceTempView("client_financing_data")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

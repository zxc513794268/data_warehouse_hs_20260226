#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_pty_account_base_info_di.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  : sas 资金账户基本信息表
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Chenry.chen
# Create Date           : 2023-02-22
# Data Source           : dwd_sas_acc_base_money_account_di,dwd_sas_pty_customer_base_info_df,dws_sas_pty_user_info_df,dwd_sas_pty_account_owner_di,dwd_sas_pty_account_owner_info_di
# Log                   :
# **************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_pty_account_base_info_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####
    # User-defined  variable
    last_date = sys.argv[1]
    t_target = 'dws_sas_pty_account_base_info_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    dwd_sas_pty_customer_base_info_df = 'dwd_sas_pty_customer_base_info_df'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    dwd_sas_pty_account_owner_di = 'dwd_sas_pty_account_owner_di'
    dwd_sas_pty_account_owner_info_di = 'dwd_sas_pty_account_owner_info_di'
    dwd_sas_acc_base_money_account_di = 'dwd_sas_acc_base_money_account_di'
    dwd_sas_acc_asset_account_df = 'dwd_sas_acc_asset_account_df'
    dwd_sas_agt_margin_contract_di = 'dwd_sas_agt_margin_contract_di'

    # Query variable
    # trade_date = spark.read.table(t_date).filter(f"(us_trade_status<>0 or sa_trade_status<>0) and trade_date<'{start_date}' ").select("trade_date").rdd.max()[0]

    ####=========================================================================SQL======================================================================================================####

    # 账户基础信息
    dws_sas_pty_account_base_info_di_00 = f"""
SELECT  bma.account_owner_id
       ,bma.id
       ,bma.priority_level
       ,bma.verify_md5
       ,bma.flag_bit
       ,bma.features
       ,bma.create_time_utc
       ,bma.update_time_utc
       ,bma.money_account_type
       ,bma.money_account_name
       ,bma.money_account_category -- 当这个值为3时，代表沙特市场的资金账户 
       ,bma.account_limit_flag
       ,bma.money_account_status
       ,bma.account_asset_level
       ,bma.open_date
       ,bma.close_date
       ,bma.remarks
       ,bma.account_marked_flag
       ,bma.new_base_money_id
       ,CASE WHEN bma.money_account_category = 1 THEN 'US-CASH'
             WHEN bma.money_account_category = 2 THEN 'US-MARGIN'
             WHEN bma.money_account_category = 3 AND (mc.margin_status_flag = 1 OR mc.facade_margin_flag = 1) AND mc.special_margin_account_flag = 0 AND mc.margin_type = 2 THEN 'SA-MARGIN-MU'
             WHEN bma.money_account_category = 3 AND (mc.margin_status_flag = 1 OR mc.facade_margin_flag = 1) AND mc.special_margin_account_flag = 0 AND mc.margin_type = 3 THEN 'SA-MARGIN-FM'
             WHEN bma.money_account_category = 3 THEN 'SA-CASH' END AS account_product
FROM
(
	SELECT  account_owner_id
	       ,id
	       ,priority_level
	       ,verify_md5
	       ,flag_bit
	       ,features
	       ,create_time_utc
	       ,update_time_utc
	       ,money_account_type
	       ,money_account_name
	       ,money_account_category -- 当这个值为3时，代表沙特市场的资金账户 
	       ,account_limit_flag
	       ,money_account_status
	       ,account_asset_level
	       ,open_date
	       ,close_date
	       ,remarks
	       ,account_marked_flag
	       ,new_base_money_id
	FROM {dwd}.{dwd_sas_acc_base_money_account_di}
	WHERE ds = '{last_date}' 
) bma
LEFT JOIN
(
	SELECT  base_money_account_id
	       ,max_by(margin_status,id)                AS margin_status
	       ,max_by(margin_type,id)                  AS margin_type
	       ,max_by(facade_margin_flag,id)           AS facade_margin_flag
	       ,MAX(IF(margin_status IN (2,3,4,8),1,0)) AS margin_status_flag
	       ,max_by(special_margin_account_flag,id)  AS special_margin_account_flag
	FROM {dwd}.{dwd_sas_agt_margin_contract_di}
	WHERE ds = '{last_date}'
	AND delete_flag = 1 -- 未删除 
	AND DATE_FORMAT('{last_date}', 'yyyyMMdd') BETWEEN margin_start_date AND COALESCE( DATE_FORMAT(margin_rescind_date, 'yyyyMMdd'), margin_end_date)
	GROUP BY  base_money_account_id
) mc
ON bma.id = mc.base_money_account_id;
        """

    # 获取客户CRM基本信息
    dws_sas_pty_account_base_info_di_01 = f""" 
    select  a.opened_time 
           ,a.english_name
           ,a.name
           ,b.client_id                                        
      from {dwd}.{dwd_sas_pty_customer_base_info_df}  a  
      left join {dws}.{dws_sas_pty_user_info_df} b
        on a.member_id = b.member_id
      group by  a.opened_time 
               ,a.english_name
               ,a.name
               ,b.client_id    
      
"""

    # 获取客户BSS基本信息
    dws_sas_pty_account_base_info_di_02 = f"""
    select  credit_ratio                                          
           ,risk_ratio                                            
           ,org_flag                                              
           ,account_owner_status                                               
           ,purchase_power_flag                                      
           ,statement_category                             
           ,wht_rate
          ,id
    from {dwd}.{dwd_sas_pty_account_owner_di} 
    where ds='{last_date}'
"""

    # 获取客户主账户标识信息
    dws_sas_pty_account_base_info_di_03 = f"""
    select  substr(account_owner_id,2) as client_id,
            pi_flag 
       from {dwd}.{dwd_sas_pty_account_owner_info_di}
      where ds='{last_date}'
      group by  substr(account_owner_id,2),
                pi_flag                                                                               
"""
    ## 资产号表
    dws_sas_pty_account_base_info_di_04 = f"""
            SELECT   base_money_account_id
                   ,max(statement_category) statement_category
            FROM {dwd}.{dwd_sas_acc_asset_account_df}
            where exchange_type IN ('P', 'SA')
            GROUP BY  
                     base_money_account_id
        """

    # 数据插入主表
    insert_sql = f"""
INSERT OVERWRITE TABLE {dws}.{t_target} partition(ds)
SELECT  /*+ COALESCE(2) */
        substr(t5.account_owner_id,2) AS client_id
       ,t5.account_owner_id
       ,t5.id                         AS fund_account
       ,t5.priority_level
       ,t5.verify_md5
       ,t5.flag_bit
       ,t5.features
       ,t5.create_time_utc
       ,t5.update_time_utc
       ,t5.money_account_type
       ,t5.money_account_name
       ,t5.money_account_category -- 当这个值为3时，代表沙特市场的资金账户 
       ,t5.account_product
       ,t5.account_limit_flag
       ,t5.money_account_status
       ,t5.account_asset_level
       ,t5.open_date
       ,t5.close_date
       ,t5.remarks
       ,t5.account_marked_flag
       ,t5.new_base_money_id
       ,t2.credit_ratio
       ,t2.risk_ratio
       ,t2.org_flag
       ,t2.account_owner_status       AS owner_status
       ,t1.opened_time                AS owner_open_date
       ,t1.english_name
       ,t1.name                       AS chinese_name
       ,t3.pi_flag
       ,t2.purchase_power_flag
       ,t4.statement_category         AS settle_category
       ,t2.wht_rate
       ,current_timestamp             AS created_time
       ,current_timestamp             AS updated_time
       ,'{last_date}'                 AS ds
FROM dws_sas_pty_account_base_info_di_00 t5
LEFT JOIN dws_sas_pty_account_base_info_di_01 t1
ON substr(t5.account_owner_id, 2) = t1.client_id
LEFT JOIN dws_sas_pty_account_base_info_di_02 t2
ON t5.account_owner_id = t2.id
LEFT JOIN dws_sas_pty_account_base_info_di_03 t3
ON substr(t5.account_owner_id, 2) = t3.client_id
LEFT JOIN dws_sas_pty_account_base_info_di_04 t4
ON t5.id = t4.base_money_account_id;
"""

    ####==========================================================================Code========================================================================================================####
    # Create temporary view
    spark.sql(dws_sas_pty_account_base_info_di_00).createOrReplaceTempView("dws_sas_pty_account_base_info_di_00")
    spark.sql(dws_sas_pty_account_base_info_di_01).createOrReplaceTempView("dws_sas_pty_account_base_info_di_01")
    spark.sql(dws_sas_pty_account_base_info_di_02).createOrReplaceTempView("dws_sas_pty_account_base_info_di_02")
    spark.sql(dws_sas_pty_account_base_info_di_03).createOrReplaceTempView("dws_sas_pty_account_base_info_di_03")
    spark.sql(dws_sas_pty_account_base_info_di_04).createOrReplaceTempView("dws_sas_pty_account_base_info_di_04")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

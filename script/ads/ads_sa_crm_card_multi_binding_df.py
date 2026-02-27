#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_crm_card_multi_binding_df.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sahm crm pay银行卡多人绑定数据
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2024-06-26
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_card_multi_binding_df").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    t_target = 'ads_sa_crm_card_multi_binding_df'

    #用户信息表
    dwd_sas_pty_member_df = 'dwd_sas_pty_member_df'

    dwd_sas_agt_member_bank_card_df = 'dwd_sas_agt_member_bank_card_df'

    dwd_sas_pty_customer_base_info_df = 'dwd_sas_pty_customer_base_info_df'


    ####===================================================================SQL==========================================================================================####

    insert_sql = f"""
    insert overwrite table {ads}.{t_target}
    SELECT  t1.id
            ,t1.member_id
            ,t3.hs_no                                                             AS sahm_id
            ,t1.region_code
            ,t1.bank_name                                                         AS bank_name_sa
            ,t1.bank_name_en
            ,t1.branch_bank_name
            ,t.card_no
            ,CASE  
                 WHEN currency_bit=1 THEN 'SAR' 
                 WHEN currency_bit=2 THEN 'USD' 
                 WHEN currency_bit=3 THEN 'SAR&USD' 
                 else currency_bit end                                           AS money_type
            ,account_name                                                        AS account_name_en
            ,""                                                                  AS account_name_sa
            ,t2.user_name_en                                                     AS user_name_en
            ,t2.user_name_sa                                                     AS user_name_sa
            -- lean_status：0-不匹配，1-匹配成功，2-匹配异常，3-匹配失败,NULL为没匹配过
           ,CASE t1.leanMatchFlag 
                WHEN  1 THEN 1 
                WHEN  2 THEN 3
                WHEN  3 THEN 2
                WHEN  0 THEN 0
                ELSE null END                                               AS lean_status  -- leanMatchFlag:1-成功,2-匹配失败,3-匹配异常
            ,CASE WHEN t1.flag_bit&2 = 2 THEN 1  ELSE 0 END                      AS deposit_record
            ,CASE WHEN t1.flag_bit&1 = 1 THEN 1  ELSE 0 END                      AS withdraw_record
            ,t1.bank_type
            ,t1.bank_info_id
            ,t1.bank_bic
            ,t1.swift_code
            ,t1.payee_address
            ,t1.bank_address
            ,'system'                                                            AS created_by
            ,'system'                                                            AS updated_by
            ,now()                                                               AS created_time
            ,now()                                                               AS updated_time
    FROM
    (
        SELECT  default.sahm_decrypt_platform(card_no) AS card_no -- 卡号
               ,COUNT(distinct member_id)              AS cnt
        FROM {dwd}.{dwd_sas_agt_member_bank_card_df}
        WHERE status = 1
        AND flag_bit & cast (power(2,3) as bigint) <> power(2,3)    -- 剔除注销用户绑卡
        GROUP BY  card_no
        HAVING cnt > 1
    ) t
    JOIN
    (
        SELECT  id
               ,bank_name
               ,bank_name_en
               ,branch_bank_name
               ,bank_type
               ,region_code
               ,bank_info_id
               ,member_id
               ,default.sahm_decrypt_platform(card_no) AS card_no -- 卡号
               ,account_name
               ,bank_bic
               ,swift_code
               ,currency_bit
               ,status
               ,flag_bit
               ,flag_version
               ,features
               ,get_json_object(features,'$.leanMatchFlag') as  leanMatchFlag
               ,payee_address
               ,bank_address
        FROM {dwd}.{dwd_sas_agt_member_bank_card_df}
        WHERE status = 1 
    ) t1
    ON t.card_no = t1.card_no
    LEFT JOIN
    (
        SELECT  member_id
               ,MAX(name)         AS user_name_sa
               ,MAX(english_name) AS user_name_en
        FROM {dwd}.{dwd_sas_pty_customer_base_info_df}
        WHERE status = 1
        GROUP BY  member_id
    ) t2
    ON t1.member_id = t2.member_id
    LEFT JOIN 
    (
        SELECT
            id as member_id
            ,hs_no
        FROM {dwd}.{dwd_sas_pty_member_df}
    ) t3
    ON t1.member_id = t3.member_id
    """
    ####=========================================================================Code======================================================================================================####
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

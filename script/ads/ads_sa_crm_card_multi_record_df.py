#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_crm_card_multi_record_df.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sahm crm pay同张银行卡存在多人业务记录数据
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
    spark = SparkSession.builder.appName("ads_sa_crm_card_multi_record_df").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    t_target = 'ads_sa_crm_card_multi_record_df'

    #用户信息表
    dwd_sas_pty_member_df = 'dwd_sas_pty_member_df'

    dwd_sas_agt_member_bank_card_df = 'dwd_sas_agt_member_bank_card_df'

    dwd_sas_pty_customer_base_info_df = 'dwd_sas_pty_customer_base_info_df'

    dwd_sas_agt_member_money_withdraw_df = 'dwd_sas_agt_member_money_withdraw_df'

    dwd_sas_agt_member_money_deposit_df = 'dwd_sas_agt_member_money_deposit_df'

    # dwd_sas_agt_broker_bank_arrival_record_df = 'dwd_sas_agt_broker_bank_arrival_record_df'

    ####===================================================================SQL==========================================================================================####
    ads_sa_crm_card_multi_record_df_01 = f"""
    WITH all_data AS
    (
        -- 多人使用同卡业务记录
        SELECT  member_id
               ,default.sahm_decrypt_platform(debit_bank_account)  AS card_no
               ,id
               ,1                                               AS business_type
               ,currency                                        AS money_type
               ,case status when 2 then 2 else 1 end            AS record_status
               ,CASE WHEN flag_bit& cast (power(2,8) as bigint) = power(2,8) THEN 1  ELSE 0 END     AS enforce_status
               ,created_date
        FROM {dwd}.{dwd_sas_agt_member_money_deposit_df}
        WHERE status IN (0, 1, 2) -- 入金状态[0:待处理;1:处理中;2:已到账;3:已退款;]
        AND flag_bit & cast (power(2,9) as bigint) <> power(2,9) -- [bit0:直接入金;bit1:虚增入金;bit2:存在UC;bit3-5:Lean查询;bit6::强制一审;bit7:强制AML审;bit8:强制二审;bit9:订正;bit10:订正过]';'，排除订正数据 
        AND flag_bit & cast (power(2,11) as bigint) <> power(2,11)    -- 剔除注销用户记录
        UNION ALL
        SELECT  member_id
               ,default.sahm_decrypt_platform(member_card_no)     AS card_no
               ,id
               ,2                                             AS business_type
               ,currency                                              AS money_type
               ,case status when 2 then 2 else 1 end     AS record_status
               ,CASE WHEN flag_bit& cast (power(2,6) as bigint) = power(2,6) THEN 1  ELSE 0 END AS enforce_status
               ,created_date
        FROM {dwd}.{dwd_sas_agt_member_money_withdraw_df}
        WHERE status in (0,1,2) -- 状态:[0:待处理;1:处理中;2:出金成功;3:已撤销;4:已驳回]
        AND flag_bit& cast (power(2,4) as bigint) <> power(2,4) -- 出金：[bit0:支付中;bit1:lean查询;bit2:lean匹配是否正常;bit3:lean匹配成功;bit4:订正;bit5:强制一审;bit6:强制二审;bit7:订正过]';
        AND flag_bit & cast (power(2,8) as bigint) <> power(2,8)    -- 剔除注销用户记录
    ) ,t_card AS (
        SELECT  card_no
               ,COUNT(distinct member_id) AS cnt
        FROM all_data  t
        GROUP BY  card_no
        HAVING cnt > 1 
    )
    SELECT  t.card_no
           ,t.id
           ,coalesce(t.member_id,t1.member_id)             AS member_id
           ,t3.hs_no                                       AS sahm_id
           ,t1.region_code
           ,t1.bank_name                                   AS bank_name_sa
           ,t1.bank_name_en                                AS bank_name_en
           ,t1.branch_bank_name
           ,t1.bank_type
           ,CASE  
                 WHEN t1.currency_bit=1 THEN 'SAR' 
                 WHEN t1.currency_bit=2 THEN 'USD' 
                 WHEN t1.currency_bit=3 THEN 'SAR&USD' 
                 else t1.currency_bit end                  AS money_type
           ,t1.account_name                                AS account_name_en
           ,""                                             AS account_name_sa
           ,t2.user_name_sa                                AS user_name_sa
           ,t2.user_name_en                                AS user_name_en
            -- lean_status：0-不匹配，1-匹配成功，2-匹配异常，3-匹配失败,NULL为没匹配过
           ,CASE t1.leanMatchFlag 
                WHEN  1 THEN 1 
                WHEN  2 THEN 3
                WHEN  3 THEN 2
                WHEN  0 THEN 0
                ELSE null END                                               AS lean_status  -- leanMatchFlag:1-成功,2-匹配失败,3-匹配异常
           ,t.business_type
           ,t.record_status
           ,t.enforce_status
           ,t.created_date
    FROM 
    (
        SELECT  t.card_no
            ,t1.member_id
            ,t1.id
            ,t1.business_type
            ,t1.money_type
            ,t1.record_status
            ,t1.enforce_status
            ,t1.created_date
        FROM t_card t
        JOIN all_data t1
        on t.card_no=t1.card_no
    ) t
    left join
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
            ,row_number() over(partition by card_no,member_id order by id) as rn
            ,account_name
            ,bank_bic
            ,swift_code
            ,currency_bit
            ,status
            ,flag_bit
            ,features
            ,get_json_object(features,'$.leanMatchFlag') as  leanMatchFlag
        FROM {dwd}.{dwd_sas_agt_member_bank_card_df}
        WHERE status = 1 
    ) t1 
    on t.card_no=t1.card_no and t.member_id=t1.member_id and t1.rn=1
    LEFT JOIN
    (
        SELECT  member_id
               ,MAX(name)         AS user_name_sa
               ,MAX(english_name) AS user_name_en
        FROM {dwd}.{dwd_sas_pty_customer_base_info_df}
        WHERE status = 1
        GROUP BY  member_id
    ) t2
    ON coalesce(t.member_id,t1.member_id) = t2.member_id
    LEFT JOIN 
    (
        SELECT
            id as member_id
            ,hs_no
        FROM {dwd}.{dwd_sas_pty_member_df}
    ) t3
    ON coalesce(t.member_id,t1.member_id) = t3.member_id
    """
    insert_sql = f"""
    insert overwrite table {ads}.{t_target}
    SELECT  
        card_no           
        ,id               
        ,member_id            
        ,sahm_id              
        ,region_code          
        ,bank_name_sa     
        ,bank_name_en     
        ,branch_bank_name 
        ,bank_type
        ,money_type        
        ,account_name_en  
        ,account_name_sa      
        ,user_name_en     
        ,user_name_sa     
        ,lean_status              
        ,business_type        
        ,record_status            
        ,enforce_status       
        ,created_date
        ,'system'                                                            AS created_by
        ,'system'                                                            AS updated_by
        ,now()                                                               AS created_time
        ,now()                                                               AS updated_time
    from ads_sa_crm_card_multi_record_df_01
    """
    ####=========================================================================Code======================================================================================================####
    spark.sql(ads_sa_crm_card_multi_record_df_01).createOrReplaceTempView("ads_sa_crm_card_multi_record_df_01")
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

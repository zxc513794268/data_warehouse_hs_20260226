#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_account_interest_log_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm-No.27 report,Record the monthly penalty interest return to the user's customer interest return
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_ast_customer_interest_log_di,dws_sas_pty_account_base_info_di,dwd_sas_agt_extended_interest_rate_di
# Log                   :
#**************************************************************************************************
# CREATE EXTERNAL TABLE sahm_ads.ads_sa_bss_report_account_interest_log_di (
# report_uuid  string comment '唯一标识regexp_replace(reflect("java.util.UUID", "randomUUID"), "-", "")',
# report_date string comment'报表日期',
# trade_date      string comment'交易日期',
# client_id          bigint comment'恒生号',
# account_owner_id   bigint comment'客户号',
# account_asset_id  bigint comment'账户资产id',
# base_money_account_id  bigint  comment  '资金号',
# english_name string  comment  '英文名',
# chinese_name string  comment  '中文名',
# account_category   string  comment  '账户类别',
# org_type   string  comment  '客户类别,1=个人；2=机构；3=自营',
# asset_status   string  comment  '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠',
# market string comment'市场',
# money_type string  comment  '币种',
# debit_start_date  string comment '欠款开始日期',
# debit_end_date string comment '欠款结束日期',
# period string comment  '欠款区间',
# debit_days int comment'欠款天数',
# principal_amount   decimal(22,7) comment '欠款金额',
# interest_rate   decimal(22,7) comment '罚息利率',
# interest_amount  decimal(22,7) comment '期间罚息金额',
# total_overdue_interest decimal(22,7) comment '总罚息',
# created_by  string  comment'创建人',
# updated_by  string  comment'更新人',
# created_time  timestamp  comment'创建时间',
# updated_time  timestamp  comment'更新时间'
# )
# COMMENT 'sahm-No.27 report,Record the monthly penalty interest return to the user's customer interest return'
# PARTITIONED BY ( 
#   ds string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3a://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_bss_report_account_interest_log_di';


from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_account_interest_log_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    target_table = 'ads_sa_bss_report_account_interest_log_di' 
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    t_customer_interest_log = 'dws_sas_ast_client_penalty_inf_di'
    t_account_owner_info = 'dws_sas_pty_account_base_info_di'
    t_extended_interest_rate = 'dwd_sas_agt_extended_interest_rate_di'

#Query variable
    #sa_status = spark.read.table("dim.dim_sa_pub_trade_date_df")\
    #    .where(f"trade_date = '{last_date}'")\
    #    .select("sa_trade_status").rdd.max()[0]


####=========================================================================SQL==========================================================================================####  
   
    # Get period debit data
    # Summarize first the summation of the amount owed by the same customer with the same fund account on the same day in different markets with the same currency and the same arrears
    # Then group and sort according to the same customer, the same fund account, the same currency, the same arrears amount
    # Then calculate the start date after each group, and finally perform group statistics according to the start date after this group
    # On the same day, unify the summary of arrears of the same fund account and the same currency for the same customer
    tmp_customer_interest_main = f"""
        SELECT  oa.client_id
               ,oa.account_owner_id
               ,oa.fund_account
               ,oa.money_type
               ,oa.principal_amount
               -- ,oa.rate_id
               -- ,oa.loan_rate_above_market
               ,oa.last_date
               ,MIN(oa.occur_date)                                AS debit_start_date
               ,MAX(oa.occur_date)                                AS debit_end_date
               ,DATEDIFF(MAX(oa.occur_date),MIN(oa.occur_date))+1 AS debit_trade_days
               ,SUM(oa.interest_amount)                           AS interest_amount
        FROM
        (
         SELECT  t.*
                ,date_sub(t.occur_date,t.rn) AS last_date
         FROM
         (
          SELECT  w.*
                 ,row_number() over (partition by w.client_id,w.fund_account,w.money_type,w.principal_amount ORDER BY w.occur_date) AS rn
          FROM
          (
           SELECT  oa.ds
                  ,oa.client_id 
                  ,oa.account_owner_id                                                           AS account_owner_id 
                  ,oa.fund_account                                                               AS fund_account 
                  ,''                                                                            AS maket_type 
                  ,oa.money_type                                                                 AS money_type
                  -- ,oa.rate_id
                  -- ,oa.loan_rate_above_market
                  ,oa.init_date AS occur_date
                  -- sum(oa.auto_principal + oa.adjust_principal) AS principal_amount_1, -- 'Amount owed'
                  ,SUM(oa.auto_penalty + oa.adjust_penalty)                                      AS interest_amount
                  ,SUM(oa.auto_principal + oa.adjust_principal)                                  AS principal_amount 
           FROM {dws}.{t_customer_interest_log} oa
           WHERE 1 = 1
           AND oa.ds <= '{last_date}'
           AND (oa.auto_penalty + oa.adjust_penalty <> 0 )
           GROUP BY  oa.client_id
                    ,oa.account_owner_id
                    ,oa.fund_account 
                    ,oa.money_type
                    -- ,oa.rate_id
                    -- ,oa.loan_rate_above_market
                    ,oa.init_date
                    ,oa.ds
                    -- oa.auto_principal + oa.adjust_principal
          )w
         )t
        )oa
        GROUP BY  oa.client_id
                 ,oa.account_owner_id
                 ,oa.fund_account
                 ,oa.money_type
                 ,oa.principal_amount
                 -- ,oa.rate_id
                 -- ,oa.loan_rate_above_market
                 ,oa.last_date
    """

    tmp_customer_interest_1 = f"""
    SELECT  regexp_replace(reflect("java.util.UUID","randomUUID"),"-","")                              AS report_uuid
            ,w.report_date 
            ,w.trade_date 
            ,w.client_id 
            ,w.account_owner_id 
            ,w.account_asset_id 
            ,w.base_money_account_id 
            ,w.english_name 
            ,w.chinese_name 
            ,CASE WHEN w.account_category = 1 THEN 'C'
                  WHEN w.account_category = 2 THEN 'M'  
                  WHEN w.account_category = 3 THEN 'Comp' ELSE w.account_category END                   AS account_category 
            ,w.org_type 
            ,w.asset_status 
            ,w.market 
            ,w.money_type
            ,replace(w.debit_start_date,'-','')                                                         AS debit_start_date
            ,replace(w.debit_end_date,'-','')                                                           AS debit_end_date
            ,w.period 
            ,w.debit_days 
            ,w.principal_amount 
            ,nvl(w.loan_rate_above_market,0.00)   as  interest_rate 
            ,w.interest_amount 
            ,SUM(w.interest_amount) over(partition by w.client_id,w.base_money_account_id,w.money_type) AS total_overdue_interest 
            ,'system'                                                                                   AS created_by
            ,'system'                                                                                   AS updated_by
            ,current_timestamp()                                                                        AS created_time
            ,current_timestamp()                                                                        AS updated_time
            ,'{last_date}'                                                                              AS ds
        FROM
        (
         SELECT  distinct replace('{last_date}','-','')                                            AS report_date
                ,replace('{last_date}','-','')                                                     AS trade_date 
                ,oa.client_id 
                ,oa.account_owner_id                                                               AS account_owner_id 
                ,0                                                                                 AS account_asset_id 
                ,oa.fund_account                                                                   AS base_money_account_id 
                ,ob.english_name 
                ,ob.chinese_name 
                ,ob.money_account_category                                                         AS account_category 
                ,ob.org_flag                                                                       AS org_type 
                ,ob.money_account_status                                                           AS asset_status 
                ,''                                                                                AS market 
                ,oa.money_type
                ,oa.debit_start_date                                                               AS debit_start_date
                ,oa.debit_end_date                                                                 AS debit_end_date
                ,concat(replace(oa.debit_start_date,'-',''),'-',replace(oa.debit_end_date,'-','')) AS period 
                ,oa.debit_trade_days                                                               AS debit_days 
                ,oa.principal_amount 
                ,oc.rate_id                                                                        AS rate_id
                ,oc.loan_rate_above_market
                ,oa.interest_amount 
         FROM tmp_customer_interest_main oa
         INNER JOIN {dws}.{t_account_owner_info} ob
         ON oa.client_id = ob.client_id AND oa.fund_account = ob.fund_account AND ob.ds = '{last_date}'
         left join (
          SELECT oa.ds
                ,oa.client_id 
                ,oa.account_owner_id 
                ,oa.fund_account 
                ,oa.money_type                                                                 AS money_type
                ,oa.rate_id
                ,oa.loan_rate_above_market
                ,oa.init_date AS occur_date
            FROM {dws}.{t_customer_interest_log} oa
           WHERE 1 = 1
             AND oa.ds <= '{last_date}'
             AND (oa.auto_penalty + oa.adjust_penalty <> 0 )
          )oc 
          on oa.account_owner_id = oc.account_owner_id AND oa.fund_account = oc.fund_account and oa.money_type = oc.money_type AND oa.debit_end_date = oc.occur_date
        )w
    """
  
####==========================================================================Code===========================================================================================####

    # Create temporary view  
    spark.sql(tmp_customer_interest_main).createOrReplaceTempView("tmp_customer_interest_main")
    spark.sql(tmp_customer_interest_1).createOrReplaceTempView("tmp_customer_interest_1")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #spark.sql("select * from tmp_customer_interest_1 where client_id = '10008928'").show()
    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + tmp_customer_interest_1)
              
if __name__ == '__main__':
    main()




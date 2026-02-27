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
# principal_amount   decimal(32,9) comment '欠款金额',
# interest_rate   decimal(32,9) comment '罚息利率',
# interest_amount  decimal(32,9) comment '期间罚息金额',
# total_overdue_interest decimal(32,9) comment '总罚息',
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
#   's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_account_interest_log_di';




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
    #last_last_status = spark.read.table("dim.dim_sa_pub_trade_date_df")\
    #    .where(f"trade_date <= '{last_date}'")\
    #    .select("trade_date").rdd.max()[0]

####=========================================================================SQL==========================================================================================####  
   
    #1.获取截止T-1日持续欠款的客户
    tmp_his_customer_interest_inf = f"""
       select report_uuid
              ,report_date
              ,trade_date
              ,client_id
              ,account_owner_id
              ,account_asset_id
              ,base_money_account_id 
              ,english_name
              ,chinese_name
              ,account_category
              ,org_type
              ,asset_status
              ,market
              ,money_type
              ,debit_start_date
              ,debit_end_date
              ,period
              ,debit_days
              ,principal_amount
              ,interest_rate
              ,interest_amount
              ,total_overdue_interest
         from {ads}.{target_table}
        where ds = date_sub('{last_date}', 1)
          and debit_end_date = replace(date_sub('{last_date}', 1),'-','')
    """
    # 获取T日欠款的客户
    tmp_curr_customer_interest_inf = f"""
        select a.occur_date as report_date
               ,a.occur_date as trade_date 
               ,a.client_id
               ,a.account_owner_id
               ,0 as account_asset_id
               ,a.base_money_account_id
               ,b.english_name
               ,b.chinese_name
               ,b.money_account_category as account_category
               ,b.org_flag as org_type
               ,b.money_account_status as asset_status
               ,'' as market
               ,a.money_type
               ,a.principal_amount 
               ,a.loan_rate_above_market as interest_rate 
               ,a.interest_amount
          from 
            (SELECT  oa.ds
                      ,oa.client_id 
                      ,oa.account_owner_id                                                           AS account_owner_id 
                      ,oa.fund_account                                                               AS base_money_account_id 
                      ,''                                                                            AS maket_type 
                      ,oa.money_type                                                                 AS money_type
                      -- ,oa.rate_id
                      ,oa.loan_rate_above_market
                      ,oa.init_date AS occur_date
                      -- sum(oa.auto_principal + oa.adjust_principal) AS principal_amount_1, -- 'Amount owed'
                      ,SUM(oa.auto_penalty + oa.adjust_penalty)                                      AS interest_amount
                      ,SUM(oa.auto_principal + oa.adjust_principal)                                  AS principal_amount 
               FROM {dws}.{t_customer_interest_log} oa
               WHERE 1 = 1
               AND oa.ds = '{last_date}'
               AND (oa.auto_penalty + oa.adjust_penalty <> 0 )
               GROUP BY  oa.client_id
                        ,oa.account_owner_id
                        ,oa.fund_account 
                        ,oa.money_type
                        -- ,oa.rate_id
                        ,oa.loan_rate_above_market
                        ,oa.init_date
                        ,oa.ds
                        -- oa.auto_principal + oa.adjust_principal
                )a 
            INNER JOIN {dws}.{t_account_owner_info} b
         ON a.account_owner_id = b.account_owner_id AND a.base_money_account_id = b.fund_account AND b.ds = '{last_date}'
    """
    # 将T日欠款的客户与历史欠款的客户进行比较:
    # type = 1 当存在且欠款金额发生变化,此类相当于新增欠款,直接插入,且把T-1日数据要拿下来 
    # type = 2 昨日没有欠款数据,关联不上,直接插入 
    # type = 3 当存在且欠款金额不变的则更新；
    # type = 4 T-1已经还清的,记录保留下来
    tmp_sum_customer_interest_inf = f"""
        select a.client_id
               ,a.account_owner_id
               ,0 as account_asset_id
               ,a.base_money_account_id
               ,a.english_name
               ,a.chinese_name
               ,a.account_category
               ,a.org_type
               ,a.asset_status
               ,a.money_type
               ,replace('{last_date}','-','') as debit_start_date
               ,replace('{last_date}','-','') as debit_end_date
               ,concat(replace('{last_date}','-',''),'-',replace('{last_date}','-','')) as period
               ,1 as debit_days
               ,a.principal_amount
               ,a.interest_rate as interest_rate
               ,a.interest_amount
               ,0 as total_overdue_interest
               ,'1' as type
          from tmp_curr_customer_interest_inf a
          join tmp_his_customer_interest_inf b 
            on a.account_owner_id = b.account_owner_id 
           and a.base_money_account_id = b.base_money_account_id
           and a.money_type = b.money_type 
           and a.principal_amount <> b.principal_amount
        union all 
        select b.client_id
               ,b.account_owner_id
               ,0 as account_asset_id
               ,b.base_money_account_id
               ,b.english_name
               ,b.chinese_name
               ,b.account_category
               ,b.org_type
               ,b.asset_status
               ,b.money_type
               ,b.debit_start_date
               ,b.debit_end_date
               ,b.period
               ,b.debit_days
               ,b.principal_amount
               ,b.interest_rate as interest_rate
               ,b.interest_amount
               ,0 as total_overdue_interest
               ,'1' as type
          from tmp_his_customer_interest_inf b  
          join tmp_curr_customer_interest_inf a
            on a.account_owner_id = b.account_owner_id 
           and a.base_money_account_id = b.base_money_account_id
           and a.money_type = b.money_type 
           and a.principal_amount <> b.principal_amount
        union all
          select a.client_id
               ,a.account_owner_id
               ,0 as account_asset_id
               ,a.base_money_account_id
               ,a.english_name
               ,a.chinese_name
               ,a.account_category
               ,a.org_type
               ,a.asset_status
               ,a.money_type
               ,replace('{last_date}','-','') as debit_start_date
               ,replace('{last_date}','-','') as debit_end_date
               ,concat(replace('{last_date}','-',''),'-',replace('{last_date}','-','')) as period
               ,1 as debit_days
               ,a.principal_amount
               ,a.interest_rate as interest_rate
               ,a.interest_amount
               ,0 as total_overdue_interest
               ,'2' as type
          from tmp_curr_customer_interest_inf a
          left join tmp_his_customer_interest_inf b 
            on a.account_owner_id = b.account_owner_id 
           and a.base_money_account_id = b.base_money_account_id
           and a.money_type = b.money_type 
          where b.base_money_account_id is null
        union all 
          select a.client_id
               ,a.account_owner_id
               ,0 as account_asset_id
               ,a.base_money_account_id
               ,a.english_name
               ,a.chinese_name
               ,a.account_category
               ,a.org_type
               ,a.asset_status
               ,a.money_type
               ,a.debit_start_date  as debit_start_date
               ,case when b.base_money_account_id is not null then date_sub(a.debit_end_date, -1) 
                     else a.debit_end_date end as debit_end_date
               ,case when b.base_money_account_id is not null then concat(replace(a.debit_start_date,'-',''),'-',replace('{last_date}','-',''))
                     else a.period end as period
               ,case when b.base_money_account_id is not null then a.debit_days+1
                     else a.debit_days end as debit_days
               ,a.principal_amount
               ,case when b.base_money_account_id is not null then b.interest_rate else a.interest_rate end as interest_rate
               ,case when b.base_money_account_id is not null then a.interest_amount+nvl(b.interest_amount,0)
                     else a.interest_amount end as interest_amount
               ,0 as total_overdue_interest
               ,'3' as type
          from tmp_his_customer_interest_inf  a
          left join tmp_curr_customer_interest_inf b 
            on a.account_owner_id = b.account_owner_id 
           and a.base_money_account_id = b.base_money_account_id
           and a.money_type = b.money_type 
           and a.principal_amount = b.principal_amount
          where b.base_money_account_id is not null
        union all 
        
        select b.client_id
               ,b.account_owner_id
               ,b.account_asset_id
               ,b.base_money_account_id
               ,b.english_name
               ,b.chinese_name
               ,b.account_category
               ,b.org_type
               ,b.asset_status
               ,b.money_type
               ,b.debit_start_date
               ,b.debit_end_date
               ,b.period
               ,b.debit_days
               ,b.principal_amount
               ,b.interest_rate as interest_rate
               ,b.interest_amount
               ,b.total_overdue_interest
               ,'4' as type
          from tmp_his_customer_interest_inf b  
          left join tmp_curr_customer_interest_inf a
            on b.account_owner_id = a.account_owner_id 
           and b.base_money_account_id = a.base_money_account_id
           and b.money_type = a.money_type 
          where a.base_money_account_id is null
    """
    # 将数据汇总插入到主表中
    tmp_target_customer_interest_main = f"""
        select regexp_replace(reflect("java.util.UUID","randomUUID"),"-","")  AS report_uuid
              ,replace('{last_date}','-','')  AS report_date 
              ,replace('{last_date}','-','')  AS trade_date 
              ,t.client_id 
              ,t.account_owner_id 
              ,t.account_asset_id 
              ,t.base_money_account_id 
              ,ob.english_name 
              ,ob.chinese_name 
              ,CASE WHEN ob.money_account_category = 1 THEN 'C'
                    WHEN ob.money_account_category = 2 THEN 'M'  
                    WHEN ob.money_account_category = 3 THEN 'Comp' ELSE ob.money_account_category END  AS account_category 
              ,ob.org_flag as org_type 
              ,ob.money_account_status as asset_status 
              ,t.market 
              ,t.money_type
              ,t.debit_start_date AS debit_start_date
              ,t.debit_end_date
              ,t.period 
              ,t.debit_days 
              ,t.principal_amount 
              ,t.interest_rate 
              ,t.interest_amount 
              ,SUM(t.interest_amount) over(partition by t.client_id,t.base_money_account_id,t.money_type) AS total_overdue_interest 
              ,'system'                                                                                   AS created_by
              ,'system'                                                                                   AS updated_by
              ,current_timestamp()                                                                        AS created_time
              ,current_timestamp()                                                                        AS updated_time
              ,'{last_date}'                                                                              AS ds
          from
            (SELECT replace('{last_date}','-','')  AS report_date 
                    ,replace('{last_date}','-','')  AS trade_date 
                    ,w.client_id 
                    ,w.account_owner_id 
                    ,w.account_asset_id 
                    ,w.base_money_account_id 
                    ,w.english_name 
                    ,w.chinese_name 
                    ,w.account_category
                    ,w.org_type 
                    ,w.asset_status 
                    ,'' AS market 
                    ,w.money_type
                    ,replace(w.debit_start_date,'-','')    AS debit_start_date
                    ,replace(nvl(w.debit_end_date,'{last_date}'),'-','') AS debit_end_date
                    ,w.period
                    ,w.debit_days 
                    ,w.principal_amount 
                    ,w.interest_rate 
                    ,w.interest_amount 
                    ,SUM(w.interest_amount) over(partition by w.client_id,w.base_money_account_id,w.money_type) AS total_overdue_interest 
              FROM tmp_sum_customer_interest_inf w 
            union all 
              SELECT  w.report_date 
                      ,w.trade_date 
                      ,w.client_id 
                      ,w.account_owner_id 
                      ,w.account_asset_id 
                      ,w.base_money_account_id 
                      ,w.english_name 
                      ,w.chinese_name 
                      ,w.account_category 
                      ,w.org_type 
                      ,w.asset_status 
                      ,w.market 
                      ,w.money_type
                      ,w.debit_start_date
                      ,w.debit_end_date
                      ,w.period 
                      ,w.debit_days 
                      ,w.principal_amount 
                      ,w.interest_rate 
                      ,w.interest_amount 
                      ,w.total_overdue_interest 
                  FROM {ads}.{target_table} w 
                  where w.ds = date_sub('{last_date}', 1)
                    and w.debit_end_date <> replace(date_sub('{last_date}', 1),'-','')
            )t
            INNER JOIN {dws}.{t_account_owner_info} ob
              ON t.account_owner_id = ob.account_owner_id AND t.base_money_account_id = ob.fund_account AND ob.ds = '{last_date}'
            
    """
  
####==========================================================================Code===========================================================================================####

    # Create temporary view  
    spark.sql(tmp_his_customer_interest_inf).createOrReplaceTempView("tmp_his_customer_interest_inf")
    spark.sql(tmp_curr_customer_interest_inf).createOrReplaceTempView("tmp_curr_customer_interest_inf")
    spark.sql(tmp_sum_customer_interest_inf).createOrReplaceTempView("tmp_sum_customer_interest_inf")
    spark.sql(tmp_target_customer_interest_main).createOrReplaceTempView("tmp_target_customer_interest_main")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #spark.sql("select * from tmp_target_customer_interest_main where account_owner_id = 410032190 and debit_start_date = '20230531'").show()
    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + tmp_target_customer_interest_main)
              
if __name__ == '__main__':
    main()




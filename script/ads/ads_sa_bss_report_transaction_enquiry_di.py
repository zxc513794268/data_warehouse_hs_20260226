#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_transaction_enquiry_di.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sgs_report_no.48
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : phil
# Create Date           :  
# Data Source           : dwd_sas_trd_security_success_entrust_di,dwd_sas_trd_execution_report_di,dws_sas_pty_user_info_df,dws_sas_pty_account_base_info_di,dwd_sas_trd_trade_view_for_app_di,dim_sa_pub_stock_basic_inf_df,dim_sa_pub_trade_date_df
# Log:
# 1. 20240414新增product字段--@byron.wu
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime



def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_transaction_enquiry_di").enableHiveSupport().getOrCreate()


    
####====================================================================== Parameter ===================================================================================================####    
#User-defined  variable
    last_date = sys.argv[1]
    target_table = 'ads_sa_bss_report_transaction_enquiry_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'


    dim = 'sahm_dim'

    source_table01 = 'dws_sas_trd_client_success_entrust_di'
    source_table02 = 'dwd_sas_trd_execution_report_di'
    source_table04 = 'dws_sas_pty_user_info_df'
    source_table05 = 'dws_sas_pty_account_base_info_di'
    source_table06 = 'dwd_sas_trd_trade_view_for_app_di'
    source_table07 = 'dim_sa_pub_stock_basic_inf_df'
    source_table08 = 'dwd_sas_trd_us_execution_report_di'
    dws_sas_ast_client_fund_inf_di = 'dws_sas_ast_client_fund_inf_di'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'

    t_dim_trade_date = 'dim_sa_pub_trade_date_df'

# 获取沙股上一个交易日日期
    last_trade_date = spark.sql(f"""select max(trade_date) as last_trade_date from {dim}.{t_dim_trade_date} where trade_date< '{last_date}' and sa_trade_status <> '0'""").select("last_trade_date").rdd.max()[0]

#Query variable
    #last_date = spark.read.table(t_date).filter(f"(us_trade_status<>0 or sa_trade_status<>0) and trade_date<'{start_date}' ").select("trade_date").rdd.max()[0] 
    
    
####=========================================================================SQL======================================================================================================####
    for start_date in (last_date, last_trade_date):
#沙股交易戳合ID获取
        ads_sa_bss_report_transaction_enquiry_di_01 = f"""
    select concat_ws(',',array_union(collect_set(a.trade_match_id_from_party ),collect_set(a.trade_matchid_from_party))) as trade_match_id_from_party,
           a.trade_view_id ,
           a.account_owner_id
      from ( select 
                    trade_view_id,
                    account_owner_id,
                    trade_match_id_from_party,
                    trade_matchid_from_party 
              from {dws}.{source_table01} a
              left join  (select distinct order_id_from_party ,
                                          id ,
                                          trade_matchid_from_party,
                                          order_id_to_party
                           from  {dwd}.{source_table02} 
                           where ds='{start_date}' and trade_matchid_from_party is not null ) b 
                      on a.order_id = b.order_id_to_party 
                     where a.market = 8 and a.ds='{start_date}' and a.type <> 2
             ) a  
    group by   trade_view_id
              ,account_owner_id 
"""
        ads_sa_bss_report_transaction_enquiry_di_02 = f"""
    select concat_ws(',',array_union(collect_set(a.exec_id_first),collect_set(a.exec_id_second))) as trade_match_id_from_party,
           a.trade_view_id ,
           a.account_owner_id
      from ( select 
                    a.trade_view_id as trade_view_id,
                    a.account_owner_id as account_owner_id,
                    a.exec_id as exec_id_first,
                    b.exec_id as exec_id_second 
              from {dws}.{source_table01} a
              left join  (select distinct order_id_from_party ,
                                          id ,
                                          exec_id,
                                          order_id_to_party
                           from  {dwd}.{source_table08} 
                           where ds='{start_date}' and exec_id is not null ) b 
                      on a.order_id = b.order_id_to_party 
                     where a.market = 2 and a.ds='{start_date}'
             ) a  
    group by   trade_view_id
              ,account_owner_id 
"""

        ads_sa_bss_report_transaction_enquiry_di_06 = f"""
        select
            trade_match_id_from_party,
            trade_view_id,
            account_owner_id
        from ads_sa_bss_report_transaction_enquiry_di_01
        UNION ALL
        select
            trade_match_id_from_party,
            trade_view_id,
            account_owner_id
        from ads_sa_bss_report_transaction_enquiry_di_02
        """
#单价明细获取
        ads_sa_bss_report_transaction_enquiry_di_05 = f"""
  select collect_list(concat(a.quantity,':',a.price)) as price_detail , 
               a.trade_view_id ,
               a.account_owner_id
          from (
               select 
               trade_view_id
                  ,account_owner_id
                  ,price
                  ,sum(quantity) as quantity
               from 
              {dws}.{source_table01} 
                 where ds='{start_date}'
                  group by   trade_view_id
                  ,account_owner_id
                  ,price ) a
        group by   a.trade_view_id
                  ,a.account_owner_id                             
    """



#经纪人获取
        ads_sa_bss_report_transaction_enquiry_di_03 = f"""
    select client_id
           ,bss_id
          ,nvl(adviser_account,1000) as  adviser_account
      from {dws}.{source_table04}
"""

#结算方式、客户类型获取
        ads_sa_bss_report_transaction_enquiry_di_04 = f"""
    select distinct client_id,
                    owner_status,
                    org_flag,
                    settle_category,
                    case when money_account_category =1 then 'C'
                         when money_account_category =2 then 'M'
                         when money_account_category =3 then 'Comp'
                    else   money_account_category end as account_type ,
                    english_name,
                    fund_account   
    from  {dws}.{source_table05} 
    where ds='{start_date}' 
"""
# 账户类型 & margin_status 获取,判断用户客户融资合约信息-- 20240414新增product字段
        ads_sa_bss_report_transaction_enquiry_di_07 = f"""
        select
             a.account_owner_id
            ,a.fund_account
            ,a.account_category
            ,b.margin_status
            ,b.margin_type
        from 
        (
            select
               account_owner_id
               ,fund_account
               ,max(money_account_category) as account_category
            from {dws}.{dws_sas_pty_account_base_info_di}
            where ds='{start_date}'
            group by account_owner_id,fund_account
        )  a
        left join 
        (
            select account_owner_id
                ,fund_account 
                ,max(margin_type) as margin_type
                ,max(margin_status) as margin_status
            from {dws}.{dws_sas_ast_client_fund_inf_di}
            where ds = '{start_date}'
            and ds = balance_log_date
            group by account_owner_id,
                fund_account
        ) b 
        on a.account_owner_id = b.account_owner_id and a.fund_account=b.fund_account
        """


# 关联数据插入主表
        insert_sql = f'''
    insert overwrite table {ads}.{target_table} partition(ds)
    select   replace('{start_date}','-','')                                              as report_date               
            ,replace(t1.trade_date,'-','')                                              as trade_date                
            ,replace(t1.holding_settle_date,'-','')                                     as sett_date     --交收日期             
            ,t1.id                                                                      as ref_no        --交易合同号
            ,t1.account_owner_id                                                        as client_id
            ,t5.owner_status                                                            as client_status  --客户状态
            ,t5.org_flag                                                                as org_flag       --客户类型
            ,t1.fund_account                                                            as fund_account
            ,concat(t1.account_owner_id,'-',t1.fund_account,'(',t5.account_type,')')    as client_code
            ,t5.english_name                                                            as english_name              
            ,case when t1.entrust_side in (1,3) then 'B' else 'S' end                   as b_s            --交易方向   B代表买，S代表卖           
            ,case when t1.entrust_side in (3,4) then 'Y' else 'N' end                   as shortsell      --交易方向 3和4，卖出开仓，买入平仓，展示为Y 为N           
            ,t1.total_quantity                                                          as total_quantity --成交总数量           
            ,t1.average_price                                                           as average_price  --成交均价格           
            ,t1.stock_code                                                              as stock_code                
            ,t1.stock_name                                                              as stock_name 
            ,stock_basic.stock_type  --股票类型                                                       
            ,t1.currency                                                                as money_type
            ,t1.exchange_type         as market                                                         --市场代码   
            ,case when t5.settle_category = 2 then 'DVP'
                  when t5.settle_category = 0 then 'NO_STEP'
                  when t5.settle_category = 3 then 'ESCROW'
             else 'COMMON'  end      as settle_category       --结算方式
             ,t1.gloss_amount                                                           as amount         --成交总金额
             ,case when t1.exchange_type='SA' then (fare0 + fare1 + fare2 + fare3 + fare4 + fare5 + farex)
                   when t1.exchange_type='K'  then (fare0 + fare1 + fare2 + fare6 + fare3 + farex)
                   when t1.exchange_type='P' and  t1.entrust_side in (1,3) then (fare0 + fare6 + farex + fare9)
                   when t1.exchange_type='P' and  t1.entrust_side in (2,4) then (fare0 + fare1 + fare2 + fare6 + farex + fare9)
            end   as total_cost                                                                           --成交总费用
            ,t1.settle_amount                                                           as settle_amount  --成交净金额           
            ,t4.adviser_account                                                         as adviser_account
            ,t1.ibond_interest                                                          as ibond_interest   --买卖债券的利息         
            ,t1.fare0                                                                   as fare0            --Commission     
            ,t1.fare1                                                                   as fare1            --k:Stamp Duty  P; US SEC Fee SA: CMA Fee    
            ,t1.fare2                                                                   as fare2            -- k:Trading Fee  P;Transaction activity fee SA: Exchange Fee
            ,t1.fare3                                                                   as fare3            --k:SFC Transaction Levy  SA:Settlement Fee
            ,t1.fare4                                                                   as fare4            -- P:Option Regulatory Fee SA:Safekeeping Fee
            ,t1.fare5                                                                   as fare5            --P:Option clearing fee SA:Clearing Fee
            ,t1.fare6                                                                   as fare6            --K:Platform fee P:Platform fee  
            ,t1.fare7                                                                   as fare7            --K:ibond Interest ibond P:Exchange Fee
            ,t1.fare8                                                                   as fare8            -- K:Trading Tariff     
            ,t1.fare9                                                                   as fare9             --K:FRC_Levy
            ,t1.farex                                                                  as farex              --K:CCASS Fee P:Delivery Fee SA:VAT
            ,t6.price_detail                                                            as price_detail       --单笔交易详情       
            ,case when t1.flag_bit>0 then 'Y' else 'N' end                              as assignment         --期权指派流水标记       
            ,t2.trade_match_id_from_party                                               as trade_match_id_from_party  --从上手券商或交易所获取的交易戳合ID
         -- 市场非美股'',美股虚拟货币展示透传的平台,美股其他类型统一上手VCL  
            ,case WHEN t1.exchange_type<>'P'  then ''
                WHEN coalesce(stock_basic.is_va_etf,0)=0 then 'VCL'
                WHEN t1.trade_platform = 1  THEN 'HKEX'
                WHEN t1.trade_platform = 2  THEN 'PHILLIP'
                WHEN t1.trade_platform = 5 THEN 'IB'
                WHEN t1.trade_platform = 6 THEN 'VT'
                WHEN t1.trade_platform = 7 THEN 'LEK'
                WHEN t1.trade_platform = 8 THEN 'ZV'
                WHEN t1.trade_platform = 9 THEN 'DMA'
                WHEN t1.trade_platform = 10 THEN 'BOOM'
                WHEN t1.trade_platform = 11 THEN 'VOLANT'
                WHEN t1.trade_platform = 12 THEN 'TDWUL' 
                WHEN t1.trade_platform = 13 THEN 'SUCCESSION'
                WHEN t1.trade_platform = 14 THEN 'CS'
                WHEN t1.trade_platform = 15 THEN 'VELOX'
                WHEN t1.trade_platform = 16 THEN 'VCS'  else 'VCL' END AS trade_platform
                  
            ,case
                when t1.status = 7 then "Rectified"
                when t1.status = 1 and get_json_object(t1.features,"$.rectifyOrigId") is not null then "Reassigned"
                else null end as rectified_type
           ,CASE WHEN t7.account_category = 3 AND t7.margin_status in (2,3,4) and t7.margin_type = 2 THEN 'MU'
                 WHEN t7.account_category = 3 AND t7.margin_status in (2,3,4) and t7.margin_type = 3 THEN 'FM' 
                 WHEN t7.account_category = 3 AND (t7.margin_status not in (2,3,4) or t7.margin_type not in (2,3)) THEN 'N'
                 ELSE 'NA' end as product   
            ,'system' as created_by
            ,'system' as updated_by
            ,current_timestamp() as created_time
            ,current_timestamp() as updated_time
            ,coalesce(stock_basic.is_va_etf,0)                          AS is_va_etf
            ,'{start_date}' as ds
      from {dwd}.{source_table06} t1
      left join ads_sa_bss_report_transaction_enquiry_di_06 t2
         on t1.id = t2.trade_view_id 
        and t1.client_id =  substr(t2.account_owner_id,2)
	  left join ads_sa_bss_report_transaction_enquiry_di_05 t6
         on t1.id = t6.trade_view_id 
        and t1.client_id =  substr(t6.account_owner_id,2)
      left join ads_sa_bss_report_transaction_enquiry_di_03 t4
       on t1.account_owner_id= t4.bss_id 
      left join ads_sa_bss_report_transaction_enquiry_di_04 t5
         on t1.fund_account =t5.fund_account    
      left join ads_sa_bss_report_transaction_enquiry_di_07 t7
         on t1.account_owner_id=t7.account_owner_id and t1.fund_account=t7.fund_account
      left join {dim}.{source_table07}  stock_basic on t1.stock_code=stock_basic.stock_code and  t1.exchange_type=stock_basic.exchange_type  and  t1.ds=stock_basic.ds                       
      where t1.ds='{start_date}'  and t1.status <> -99  and NVL(t1.stock_type,999) <> 8192
    '''

####==========================================================================Code========================================================================================================####
    
    # Create temporary view
        spark.sql(ads_sa_bss_report_transaction_enquiry_di_01).createOrReplaceTempView("ads_sa_bss_report_transaction_enquiry_di_01")
        spark.sql(ads_sa_bss_report_transaction_enquiry_di_02).createOrReplaceTempView("ads_sa_bss_report_transaction_enquiry_di_02")
        spark.sql(ads_sa_bss_report_transaction_enquiry_di_06).createOrReplaceTempView("ads_sa_bss_report_transaction_enquiry_di_06")
        spark.sql(ads_sa_bss_report_transaction_enquiry_di_05).createOrReplaceTempView("ads_sa_bss_report_transaction_enquiry_di_05")
        spark.sql(ads_sa_bss_report_transaction_enquiry_di_03).createOrReplaceTempView("ads_sa_bss_report_transaction_enquiry_di_03")
        spark.sql(ads_sa_bss_report_transaction_enquiry_di_04).createOrReplaceTempView("ads_sa_bss_report_transaction_enquiry_di_04")
        spark.sql(ads_sa_bss_report_transaction_enquiry_di_07).createOrReplaceTempView("ads_sa_bss_report_transaction_enquiry_di_07")

    # Load partition data
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(insert_sql)


if __name__ == '__main__':
    main()



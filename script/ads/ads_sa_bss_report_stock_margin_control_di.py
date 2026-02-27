#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_bss_report_stock_margin_control_di.py
# Program Version       : V1.00
# Function Description  : ads_report_script
# Business Description  : sahm 风控项目
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : wind.wang
# Create Date           : 2023-11-15
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def execute(ds, spark):
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    t_target = 'ads_sa_bss_report_stock_margin_control_di'

    ds1_dict = spark.sql(f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds}' and sa_trade_status + us_trade_status > 0 order by trade_date desc limit 1""").collect()[0].asDict()
    ds1=ds1_dict["trade_date"]

    ds2_dict = spark.sql(f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds1}' and sa_trade_status + us_trade_status > 0 order by trade_date desc limit 1""").collect()[0].asDict()
    ds2=ds2_dict["trade_date"]

    us_ds1_dict = spark.sql(f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds}' and sa_trade_status + us_trade_status  > 0  order by trade_date desc limit 1""").collect()[0].asDict()
    us_ds1=us_ds1_dict["trade_date"]
    us_ds2_dict = spark.sql(f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{us_ds1}' and sa_trade_status + us_trade_status  > 0 order by trade_date desc limit 1""").collect()[0].asDict()
    us_ds2=us_ds2_dict["trade_date"]
    spark.sql(f"""
insert overwrite table temp.{t_target} partition(ds='{ds}')
SELECT
    stock_inf.init_date           as init_date
    ,price_inf.trade_date           as trade_date
    ,stock_inf.stock_account      as stock_account
    ,stock_inf.member_id          as member_id
    ,stock_inf.client_id          as client_id
    ,stock_inf.stock_code         as stock_code
    ,stock_inf.stock_name_en      as stock_name_en
    ,stock_inf.delivery_quantity  as delivery_quantity
    ,case when stock_inf.money_type = 'SAR' then margin_sa_2.current_quantity  else  margin_us_2.current_quantity end as settle_t2_share
    ,case when stock_inf.money_type = 'SAR' then margin_sa_1.current_quantity  else  margin_us_1.current_quantity end as settle_t1_share
    ,stock_inf.current_quantity   as current_quantity
    ,stock_inf.exchange_type      as exchange_type
    ,stock_inf.deri_stock_code    as deri_stock_code
    ,stock_inf.stock_type         as stock_type
    ,case when stock_inf.stock_type = 8192 then price_inf.last_price else '-' end as underlying_price    
    ,case when stock_inf.stock_type != 8192 then '-'
          else case when stock_inf.position_status = 2 and option_info.option_type = 'C' then stock_inf.current_quantity * stock_inf.delivery_quantity * price_inf.last_price
                    when stock_inf.position_status = 2 and option_info.option_type = 'P' then stock_inf.current_quantity * stock_inf.delivery_quantity * option_info.strike_price
                    else '0'
               end 
     end as exposure
    ,stock_inf.money_type         as money_type 
    ,stock_inf.last_price         as last_price
    ,stock_inf.market_value       as market_value
    ,option_info.option_type        as option_type
    ,stock_inf.margin_init_amount  as init_margin_amount
    ,stock_inf.margin_keep_amount  as keep_margin_amount
    ,penalty_detail.auto_short_penalty as short_sell_interest
    ,0 as dividend_payable    
    ,0 as total_reduced_im    
    ,0 as total_reduced_mm    
    ,stock_inf.position_status position_status
from (
  select 
    init_date
    ,stock_code
    ,exchange_type
    ,stock_account
    ,member_id
    ,client_id
    ,deri_stock_code
    ,stock_name_en
    ,stock_type
    ,delivery_quantity
    ,settle_t2_share
    ,settle_t1_share
    ,current_quantity
    ,money_type
    ,last_price
    ,market_value
    ,margin_init_amount
    ,margin_keep_amount
    ,position_status
  FROM 
    sahm_dws.dws_sas_ast_client_stock_inf_di
  where 
    ds = '{ds}'
) stock_inf
left join(
  select 
    fund_account
    ,money_account_category
  from
    sahm_dws.dws_sas_pty_account_base_info_di
  where
    ds = '{ds}'
) account_info
on 
  stock_inf.stock_account = account_info.fund_account
left join(
  select 
    stock_code
    ,exchange_type
    ,option_type
    ,strike_price
  from 
    sahm_dim.dim_sa_pub_stock_basic_inf_df
  where 
    ds = '{ds}'
) option_info
on 
  stock_inf.stock_code = option_info.stock_code
  and stock_inf.exchange_type = option_info.exchange_type
left join (
  select 
    init_date
    ,trade_date
    ,market_type
    ,money_type
    ,stock_code
    ,last_price
  FROM 
    sahm_dws.dws_sas_var_stock_price_inf_di
  where 
    ds = '{ds}'
) price_inf
on 
  stock_inf.deri_stock_code = price_inf.stock_code
  and stock_inf.exchange_type = price_inf.market_type
left join (
  select 
    client_id
    ,fund_account
    ,exchange_type
    ,currency
    ,balance_log_date
    ,trade_date
    ,asset_account_id
    ,account_owner_id
    ,stock_id
    ,stock_code
    ,auto_short_penalty + adjust_short_penalty as auto_short_penalty
  from 
    sahm_dwd.dwd_sas_ast_short_penalty_detail_di
  where 
    ds = '{ds}'
    and status <> -99
) penalty_detail ON
  stock_inf.stock_code = penalty_detail.stock_code
  and stock_inf.exchange_type = penalty_detail.exchange_type
  and stock_inf.stock_account = penalty_detail.fund_account
  and stock_inf.client_id = penalty_detail.client_id
  and stock_inf.money_type = penalty_detail.currency
left join(
  select 
    stock_account
    ,stock_code
    ,money_type
    ,exchange_type
    ,current_quantity
  from 
    sahm_ads.ads_sa_bss_report_stock_margin_control_di
  where
    ds = '{ds1}'
) margin_sa_1
on 
  stock_inf.stock_account = margin_sa_1.stock_account
  and stock_inf.stock_code = margin_sa_1.stock_code
  and stock_inf.money_type = margin_sa_1.money_type
  and stock_inf.exchange_type = margin_sa_1.exchange_type
left join(
  select 
    stock_account
    ,stock_code
    ,money_type
    ,current_quantity
    ,exchange_type
  from 
    sahm_ads.ads_sa_bss_report_stock_margin_control_di
  where
    ds = '{ds2}'
) margin_sa_2
on 
  stock_inf.stock_account = margin_sa_2.stock_account
  and stock_inf.stock_code = margin_sa_2.stock_code
  and stock_inf.money_type = margin_sa_2.money_type
  and stock_inf.exchange_type = margin_sa_2.exchange_type
left join(
  select 
    stock_account
    ,stock_code
    ,money_type
    ,exchange_type
    ,current_quantity
  from 
    sahm_ads.ads_sa_bss_report_stock_margin_control_di
  where
    ds = '{us_ds1}'
) margin_us_1
on 
  stock_inf.stock_account = margin_us_1.stock_account
  and stock_inf.stock_code = margin_us_1.stock_code
  and stock_inf.money_type = margin_us_1.money_type
  and stock_inf.exchange_type = margin_us_1.exchange_type
left join(
  select 
    stock_account
    ,stock_code
    ,money_type
    ,exchange_type
    ,current_quantity
  from 
    sahm_ads.ads_sa_bss_report_stock_margin_control_di
  where
    ds = '{us_ds2}'
) margin_us_2
on 
  stock_inf.stock_account = margin_us_2.stock_account
  and stock_inf.stock_code = margin_us_2.stock_code
  and stock_inf.money_type = margin_us_2.money_type
  and stock_inf.exchange_type = margin_us_2.exchange_type
  """)

    spark.sql(f"""
    insert overwrite table {ads}.{t_target} partition(ds='{ds}')
    SELECT
        init_date               
        ,trade_date              
        ,stock_account           
        ,member_id               
        ,client_id               
        ,stock_code              
        ,stock_name_en           
        ,delivery_quantity       
        ,settle_t2_share         
        ,settle_t1_share         
        ,current_quantity        
        ,exchange_type           
        ,deri_stock_code         
        ,stock_type              
        ,underlying_price        
        ,exposure                
        ,money_type              
        ,last_price              
        ,market_value            
        ,option_type             
        ,init_margin_amount      
        ,keep_margin_amount      
        ,short_sell_interest     
        ,dividend_payable        
        ,total_reduced_im        
        ,total_reduced_mm        
        ,position_status         
    from temp.{t_target}
    where ds = '{ds}'
    """)


def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_stock_margin_control_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####

    ds = str(sys.argv[1])
    #start_date = '2023-01-05'
    ds1_dict = spark.sql(f"""select trade_date from sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{ds}' and sa_trade_status = 1 order by trade_date desc limit 1""").collect()[0].asDict()
    ds1=ds1_dict["trade_date"]

    execute(ds1, spark)
    execute(ds, spark)



if __name__ == '__main__':
    main()

#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_stock_attention_rank_di.py
# Program Version       : V1.00
# Function Description  : 
# Business Description  : Saudi core business indicators
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : kaden
# Create Date           : 2023-07-13
# Data Source           : dim_sa_pub_stock_basic_inf_df, dwd_sas_trd_member_optional_stock_df
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import sys
import datetime

def is_saturday(date_string):
    date = datetime.datetime.strptime(date_string, '%Y-%m-%d')
    return date.weekday() == 5

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_stock_attention_rank_di").enableHiveSupport().getOrCreate()
    
    
    
####====================================================================== Parameter ===================================================================================================####    
#User-defined  variable
    
    last_date = sys.argv[1]

    sar_date = None

    saturday = is_saturday(last_date)

    if saturday:
        sar_date = last_date

    target_table = 'ads_sa_data_stock_attention_rank_di'
    dwd = 'sahm_dwd'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    source_table01 = 'dwd_sas_trd_member_optional_stock_df'
    source_table02 = 'dim_sa_pub_stock_basic_inf_df'
#Query variable 
     
    
####=========================================================================SQL======================================================================================================####
    #关联dim维表需要市场字段，此处根据stock_code判断市场划分
    ads_data_stock_attention_rank_di_00 = f"""
        select member_id
            ,stock_code
            ,if(upper(substr(stock_code,-3)) in ('.SA','.HK'),substr(stock_code,1,length(stock_code)-3),stock_code) as security_code
            ,case
                when upper(substr(stock_code,-3))='.SA' then 'SA'
                when upper(substr(stock_code,-3))='.HK' then 'K'
                else 'P' end as exchange_type   -- 沙特引入港股或者沙股期权时需要注意是否符合市场划分逻辑
        from {dwd}.{source_table01}
        where deleted=0
    """
    ads_data_stock_attention_rank_di_01 = f"""
        select attention_num,
               security_code as stock_code,
               'SA' as exchange_type,
               row_number()over(order by attention_num desc) as rank
        from ( select count(distinct member_id) as attention_num, 
                       security_code
                from ads_data_stock_attention_rank_di_00
                where exchange_type = 'SA'                         
                group by security_code
        ) t
    """


    ads_data_stock_attention_rank_di_02 =f"""
        select  
               t1.exchange_type as exchange_type,       
               t1.stock_code as stock_code,
               t1.attention_num as attention_num,
               t1.rank as rank,
               case
                    when t2.attention_num is null then t1.attention_num
                    when (t1.attention_num - t2.attention_num) < 0 then 0
                    else (t1.attention_num - t2.attention_num)
                end as day_add_attention_num,
                case
                    when t3.attention_num is null then t1.attention_num
                    when (t1.attention_num - t3.attention_num) < 0 then 0
                    else (t1.attention_num - t3.attention_num)
                end as week_add_attention_num
        from ads_data_stock_attention_rank_di_01 t1
        left join (select
                            attention_num,
                            stock_code,
                            stock_market
                    from {ads}.{target_table}
                    where ds = date_sub('{last_date}',1)    
                    and stock_market = 'SA'
        )t2
        on t2.stock_code = t1.stock_code
        left join (select
                            attention_num,
                            stock_code,
                            stock_market
                    from {ads}.{target_table} 
                    where ds = date_sub('{last_date}',  dayofweek('{last_date}'))
                    and stock_market = 'SA'
        )t3
        on t3.stock_code = t1.stock_code
    """

    ads_data_stock_attention_rank_di_03 = f"""
        select attention_num,
               security_code as stock_code,
               'P' as exchange_type,
               row_number()over(order by attention_num desc) as rank
        from ( select count(distinct member_id) as attention_num, 
                       security_code
                from ads_data_stock_attention_rank_di_00
                where exchange_type = 'P'                           
                group by security_code
        ) t
    """

    ads_data_stock_attention_rank_di_04 =f"""
        select  
               t1.exchange_type as exchange_type,     
               t1.stock_code as stock_code,
               t1.attention_num as attention_num,
               t1.rank as rank,
               case
                    when t2.attention_num is null then t1.attention_num
                    when (t1.attention_num - t2.attention_num) < 0 then 0
                    else (t1.attention_num - t2.attention_num)
               end as day_add_attention_num,
               case
                    when t3.attention_num is null then t1.attention_num
                    when (t1.attention_num - t3.attention_num) < 0 then 0
                    else (t1.attention_num - t3.attention_num)
               end as week_add_attention_num
        from ads_data_stock_attention_rank_di_03 t1
        left join (select
                            attention_num,
                            stock_code,
                            stock_market
                    from {ads}.{target_table}
                    where ds = date_sub('{last_date}',1)
                    and stock_market = 'P'
        )t2
        on t2.stock_code = t1.stock_code
        left join (select
                            attention_num,
                            stock_code,
                            stock_market
                    from {ads}.{target_table} 
                    where ds = date_sub('{last_date}',  dayofweek('{last_date}'))
                    and stock_market = 'P'
        )t3
        on t3.stock_code = t1.stock_code
    """

    ads_data_stock_attention_rank_di_05 = f"""
        select  
               exchange_type,          
               stock_code,
               attention_num,
               rank,
               day_add_attention_num,
               row_number() over(order by day_add_attention_num desc) as day_add_rank,
               week_add_attention_num,
               row_number() over(order by week_add_attention_num desc) as week_add_rank
        from ads_data_stock_attention_rank_di_02
        union all 
        select
               exchange_type,           
               stock_code,
               attention_num,
               rank,
               day_add_attention_num,
               row_number() over(order by day_add_attention_num desc) as day_add_rank,
               week_add_attention_num,
               row_number() over(order by week_add_attention_num desc) as week_add_rank
        from ads_data_stock_attention_rank_di_04
    """
    
# insert main table
    insert_sql = f"""
    insert overwrite table {ads}.{target_table} partition(ds) 
                        select   
                                '{last_date}' as init_date,
                                '{sar_date}' as week_date,
                                a.exchange_type as stock_market,
                                b.stock_name_en as stock_name,
                                a.stock_code as stock_code,
                                a.attention_num as attention_num,
                                a.rank as main_rank,
                                a.day_add_attention_num as day_add_attention_num,
                                a.day_add_rank as day_add_rank,
                                a.week_add_attention_num as week_add_attention_num,
                                a.week_add_rank as week_add_rank,
                                now() as created_date,
                                '{last_date}' as ds    
                        from ads_data_stock_attention_rank_di_05 a
                        left join(
                            select
                                if(stock_type='OPTION',security_code,stock_code) AS stock_code,
                                stock_name_en,
                                exchange_type
                                from {dim}.{source_table02} where ds = '{last_date}'
                        ) b
                        on a.stock_code = b.stock_code and a.exchange_type = b.exchange_type
    """


    
####==========================================================================Code========================================================================================================####
    # Create temporary view
    spark.sql(ads_data_stock_attention_rank_di_00).createOrReplaceTempView("ads_data_stock_attention_rank_di_00")
    spark.sql(ads_data_stock_attention_rank_di_01).createOrReplaceTempView("ads_data_stock_attention_rank_di_01")
    spark.sql(ads_data_stock_attention_rank_di_02).createOrReplaceTempView("ads_data_stock_attention_rank_di_02")
    spark.sql(ads_data_stock_attention_rank_di_03).createOrReplaceTempView("ads_data_stock_attention_rank_di_03")
    spark.sql(ads_data_stock_attention_rank_di_04).createOrReplaceTempView("ads_data_stock_attention_rank_di_04")
    spark.sql(ads_data_stock_attention_rank_di_05).createOrReplaceTempView("ads_data_stock_attention_rank_di_05")


    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)

if __name__ == '__main__':
    main()










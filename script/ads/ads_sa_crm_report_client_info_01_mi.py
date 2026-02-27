#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_crm_report_client_info_01_mi.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  :
# Parameter Description :
# Execution Frequency   ：month
# Author                : Seven
# Create Date           : 2023-06-16
# Data Source           : ads_sa_crm_report_client_detail_di,dwd_sas_pty_customer_address_info_df,dwd_sas_pty_customer_base_info_df,dwd_sas_agt_quote_statement_data_df,dwd_sas_agt_biz_access_control_df
# Log                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
import sys


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_report_client_info_01_mi").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter =====================================================================================####

    last_date = str(sys.argv[1])

    target_table = 'sahm_ads.ads_sa_crm_report_client_info_01_mi'
    ads_sa_crm_report_client_detail_di = 'sahm_ads.ads_sa_crm_report_client_detail_di'
    dwd_sas_pty_customer_address_info_df = 'sahm_dwd.dwd_sas_pty_customer_address_info_df'
    dwd_sas_pty_customer_base_info_df = 'sahm_dwd.dwd_sas_pty_customer_base_info_df'
    dwd_sas_agt_quote_statement_data_df = 'sahm_dwd.dwd_sas_agt_quote_statement_data_df'
    dwd_sas_agt_biz_access_control_df = 'sahm_dwd.dwd_sas_agt_biz_access_control_df'
    dwd_sas_agt_hq_permission_address_info_df = 'sahm_dwd.dwd_sas_agt_hq_permission_address_info_df'
    dwd_sa_pub_dict_region_sa_df = 'sahm_dwd.dwd_sa_pub_dict_region_sa_df'
    dwd_sas_pty_member_df = 'sahm_dwd.dwd_sas_pty_member_df'


    # Query variable
    curr_month = spark.sql(f"""
            select date_format(date_add('{last_date}',-4),'yyyy-MM') as curr_month
            """).first().curr_month
    curr_month_first_day = spark.sql(f"""
                select date_format(date_add('{last_date}',-4),'yyyy-MM-01') as curr_month_first_day
                """).first().curr_month_first_day

    curr_month_last_day = spark.sql(f"""
                   select  last_day(date_format(date_add('{last_date}',-4),'yyyy-MM-01')) as curr_month_last_day
                    """).first().curr_month_last_day
    day_of_month = spark.sql(f"""
                   select dayofmonth(last_day('{curr_month_last_day}')) as day_of_month
                    """).first().day_of_month  
    # TODO 终端类型
    ####=========================================================================SQL==========================================================================================####

    base_data = f'''
        select 
        a.member_id,
        a.hs_no,
        a.address,
        a.market_type,
        a.hq_permission,
        a.exchange,
        case when a.client_type in (1,2) then 'Mobile'
            else 'online' end client_type,
        date_format(a.visited_time,'yyyy-MM-dd') visited_time
        from {ads_sa_crm_report_client_detail_di} a 
        where ds >= date_add('{curr_month_first_day}' , -7)
                    and ds <= date_add('{curr_month_last_day}' , 7)
                    and visited_time >= '{curr_month_first_day}'
                    and date_format(visited_time,'yyyy-MM-dd') <= '{curr_month_last_day}' and a.client_type in (1,2,7,8,15) 
    '''
    # Nasdaq Basic
    base_data_1 = '''
    select member_id,hs_no,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
    from base_data 
    where  hq_permission= 'BASIC' and market_type = 'US'
    group by member_id,hs_no
    '''

    insert_sql_1 = f'''
    select 
    a.member_id,
    a.hs_no,
    concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
    '001' as rep_obj,
    c.name,
    nvl(d.name,c.english_name),
    case when e.member_id is null then '001' else '002' end  as client_type,
    '',
    'Nasdaq Basic' as product_name,
    '-',
    sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
    '' as addr_2,
    '' as addr_3,
    nvl(f.city,nvl(b.city,'-')) as city,
    nvl(f.district,nvl(b.district,'-')) as state,
    b.postal_code as zip,
    nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
    0,
    1 as unit,
    'USD' as money_type,
    1,
    1,
    '001',
    date_format(a.mintime,'yyyyMMdd'),
    date_format(a.maxtime,'yyyyMMdd'),
    '001'  as free_flag,
    0 as version_type,
    0 as is_professional_investor,
    0 as  first_visit_flag
    from base_data_1 a 
    left join {dwd_sas_pty_customer_address_info_df} b 
        on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1 
    left join {dwd_sas_pty_customer_base_info_df} c 
        on a.member_id = c.member_id and c.status = 1
    left join {dwd_sas_agt_quote_statement_data_df} d 
        on a.member_id = d.member_id and d.type = 0 and d.status = 1
    left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
    where biz_type="QUOTATION_REPORT_US_NASDAQ_BASIC" and  status=1 and control_type = 1) e 
        on a.member_id = e.member_id
    left join (
    select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city,  a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
    on a.city = b.id   
    where a.type = 1 and a.sub_type = 3 and a.status = 1 and b.deleted = 0     
    ) f on a.member_id = f.member_id
    left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 
    '''

    # NASDAQ TotalView
    base_data_2 = '''
        select member_id,hs_no,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
        from base_data 
        where  hq_permission= 'TOTALVIEW' and market_type = 'US'
        group by member_id,hs_no
        '''

    insert_sql_2 = f'''
 select 
    a.member_id, 
    a.hs_no,
    concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
    '001' as rep_obj,
    c.name,
    nvl(d.name,c.english_name),
    case when e.member_id is null then '001' else '002' end  as client_type,
    '',
    'TotalView' as product_name,
    '-',
    sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
    '' as addr_2,
    '' as addr_3,
    nvl(f.city,nvl(b.city,'-')) as city,
    nvl(f.district,nvl(b.district,'-')) as state,
    b.postal_code as zip,
    nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
    0,
    1 as unit,
    'USD' as money_type,
    1,
    1,
    '001',
    date_format(a.mintime,'yyyyMMdd'),
    date_format(a.maxtime,'yyyyMMdd'),
    '001'  as free_flag,
    0 as version_type,
    0 as is_professional_investor,
    0 as  first_visit_flag
    from base_data_2 a 
    left join {dwd_sas_pty_customer_address_info_df} b 
        on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1

    left join {dwd_sas_pty_customer_base_info_df} c 
        on a.member_id = c.member_id and c.status = 1
    left join {dwd_sas_agt_quote_statement_data_df} d 
        on a.member_id = d.member_id and d.type = 0 and d.status = 1
    left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
    where biz_type="QUOTATION_REPORT_US_NASDAQ_TOTALVIEW" and  status=1 and control_type = 1) e 
        on a.member_id = e.member_id
    left join (
    select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city,  a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
    on a.city = b.id 
    where a.type = 1 and a.sub_type = 3 and a.status = 1 and b.deleted = 0     
    ) f on a.member_id = f.member_id
    left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 
        '''

    # Best Price Private Use
    base_data_3_1 = f'''
                select a.member_id,hs_no,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
                from base_data  a 
                 left join (select member_id, max(end_time) as end_time
                                  from {target_table}
                                  where ds < '{curr_month}'
                                    and ds >= date_format(add_months(trunc('{last_date}', 'MM'), -3), 'yyyy-MM')
                                    and product_name = 'Best Price Private Use'
                                  group by member_id) b on a.member_id = b.member_id
                where  hq_permission= 'SA1'
                and date_format(a.visited_time, 'yyyyMMdd') > nvl(b.end_time, '00000000')
                group by a.member_id,hs_no
                '''

    insert_sql_3_1 = f'''
         select 
        a.member_id,
        a.hs_no,
        concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
        '000' as rep_obj,
        c.name,
        nvl(d.name,c.english_name),
        case when e.member_id is null then '001' else '002' end  as client_type,
        '',
        'Best Price Private Use'  as product_name,
        '-',
        sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
        '' as addr_2,
        '' as addr_3,
        nvl(f.city,nvl(b.city,'-')) as city,
        nvl(f.district,nvl(b.district,'-')) as state,
        b.postal_code as zip,
        nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
        0,
        1 as unit,
        'SAR' as money_type,
        30 ,
        30 ,
        '001',
        date_format(a.mintime,'yyyyMMdd'),
        date_format(date_add(a.mintime,{day_of_month}),'yyyyMMdd'), 
        '001'  as free_flag,
        0 as version_type,
        0 as is_professional_investor,
        case when r.member_id is not null then 1 else 0 end  as first_visit_flag
        from base_data_3_1 a 
        left join {dwd_sas_pty_customer_address_info_df} b 
            on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1
        left join {dwd_sas_pty_customer_base_info_df} c 
            on a.member_id = c.member_id and c.status = 1
        left join {dwd_sas_agt_quote_statement_data_df} d 
            on a.member_id = d.member_id and d.type = 1 and d.status = 1
        left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
        where biz_type = "QUOTATION_REPORT_SAU_PRIVATE_USE" and  status=1 and control_type = 1) e 
            on a.member_id = e.member_id
        left join (
    select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city,  a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
    on a.city = b.id 

    where a.type = 2 and a.sub_type = 3 and a.status = 1 and b.deleted = 0
    ) f on a.member_id = f.member_id
    left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 
    left join (select distinct  member_id from {dwd_sas_agt_biz_access_control_df} where status = 1 and deleted = 0 and biz_type = "QUOTATION_REPORT_SAU_BEST_PRICE_PRIVATE_USE") r 
            on a.member_id = r.member_id
                '''

    # Market Depth Private Use
    base_data_4_1 = f'''
                select a.member_id,hs_no,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
                from base_data a 
                 left join (select member_id, max(end_time) as end_time
                                  from {target_table}
                                  where ds < '{curr_month}'
                                    and ds >= date_format(add_months(trunc('{last_date}', 'MM'), -3), 'yyyy-MM')
                                    and product_name = 'Market Depth Private Use'
                                  group by member_id) b on a.member_id = b.member_id
                where  hq_permission= 'SA2'
                and date_format(a.visited_time, 'yyyyMMdd') > nvl(b.end_time, '00000000')
                group by a.member_id,hs_no
                '''

    insert_sql_4_1 = f'''
         select 
        a.member_id,
        a.hs_no,
        concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
        '000' as rep_obj,
        c.name,
       nvl(d.name,c.english_name),
        case when e.member_id is null then '001' else '002' end  as client_type,
        '',
        'Market Depth Private Use'  as product_name,
        '-',
    sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
    '' as addr_2,
    '' as addr_3,
    nvl(f.city,nvl(b.city,'-')) as city,
    nvl(f.district,nvl(b.district,'-')) as state,
    b.postal_code as zip,
    nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
        0,
        1 as unit,
        'SAR' as money_type,
        50 ,
        50 ,
        '001',
        date_format(a.mintime,'yyyyMMdd'),
         date_format(date_add(a.mintime,{day_of_month}),'yyyyMMdd'), 
        '001'  as free_flag,
        0 as version_type,
        0 as is_professional_investor,
        case when r.member_id is not  null then 1 else 0 end  as first_visit_flag
        from base_data_4_1 a 
        left join {dwd_sas_pty_customer_address_info_df} b 
            on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1

        left join {dwd_sas_pty_customer_base_info_df} c 
            on a.member_id = c.member_id and c.status = 1
        left join {dwd_sas_agt_quote_statement_data_df} d 
            on a.member_id = d.member_id and d.type = 1 and d.status = 1
        left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
        where biz_type = "QUOTATION_REPORT_SAU_PRIVATE_USE" and  status=1 and control_type = 1) e 
            on a.member_id = e.member_id
        left join (
    select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city,  a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
    on a.city = b.id 

    where a.type = 2 and a.sub_type = 3 and a.status = 1 and b.deleted = 0     
    ) f on a.member_id = f.member_id
    left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 
    left join (select distinct  member_id from {dwd_sas_agt_biz_access_control_df} where status = 1 and deleted = 0 and biz_type = "QUOTATION_REPORT_SAU_MARKET_DEPTH_PRIVATE_USE") r 
            on a.member_id = r.member_id
                '''

    # Premium Private Use
    base_data_5_1 = f'''
                select a.member_id,hs_no,min(visited_time) mintime,max(visited_time) maxtime,count(distinct client_type) terminal
                from base_data a 
                 left join (select member_id, max(end_time) as end_time
                                  from {target_table}
                                  where ds < '{curr_month}'
                                    and ds >= date_format(add_months(trunc('{last_date}', 'MM'), -3), 'yyyy-MM')
                                    and product_name = 'Premium Private Use'
                                  group by member_id) b on a.member_id = b.member_id
                where  hq_permission= 'SA3'
                and date_format(a.visited_time, 'yyyyMMdd') > nvl(b.end_time, '00000000')
                group by a.member_id,hs_no
                '''

    insert_sql_5_1 = f'''
         select 
        a.member_id,
        a.hs_no,
        concat(substr('{curr_month}',0,4),substr('{curr_month}',6,2)),
        '000' as rep_obj,
        c.name,
        nvl(d.name,c.english_name),
        case when e.member_id is null then '001' else '002' end  as client_type,
        '',
        'Premium Private Use'  as product_name,
        '-',
    sahm_decrypt_platform(nvl(d.address,nvl(b.address,'-'))) as addr,
    '' as addr_2,
    '' as addr_3,
    nvl(f.city,nvl(b.city,'-')) as city,
    nvl(f.district,nvl(b.district,'-')) as state,
    b.postal_code as zip,
    nvl(d.country_code,nvl(f.country,nvl(c.nationality_code,g.country_code)) ) ,
        0,
        1 as unit,
        'SAR' as money_type,
        75 ,
        75 ,
        '001',
        date_format(a.mintime,'yyyyMMdd'),
         date_format(date_add(a.mintime,{day_of_month}),'yyyyMMdd'), 
        '001'  as free_flag,
        0 as version_type,
        0 as is_professional_investor,
        case when r.member_id is not null then 1 else 0 end  as first_visit_flag
        from base_data_5_1 a 
        left join {dwd_sas_pty_customer_address_info_df} b 
            on a.member_id = b.member_id and  b.address_type  =2003 and b.status = 1

        left join {dwd_sas_pty_customer_base_info_df} c 
            on a.member_id = c.member_id and c.status = 1
        left join {dwd_sas_agt_quote_statement_data_df} d 
            on a.member_id = d.member_id and d.type = 1 and d.status = 1
        left join (select member_id from {dwd_sas_agt_biz_access_control_df} 
        where biz_type = "QUOTATION_REPORT_SAU_PRIVATE_USE" and  status=1 and control_type = 1) e 
            on a.member_id = e.member_id
        left join (
    select   a.member_id ,a.country, if(a.flag_bit & 1 >0 , a.city, b.name) as city,  a.district  from {dwd_sas_agt_hq_permission_address_info_df} a left join {dwd_sa_pub_dict_region_sa_df} b 
    on a.city = b.id 
    where a.type = 2 and a.sub_type = 3 and a.status = 1 and b.deleted = 0     
    ) f on a.member_id = f.member_id
    left join {dwd_sas_pty_member_df} g on a.member_id = g.id and g.status = 1 
    left join (select distinct  member_id from {dwd_sas_agt_biz_access_control_df} where status = 1 and deleted = 0 and biz_type = "QUOTATION_REPORT_SAU_PREMIUM_PRIVATE_USE") r 
            on a.member_id = r.member_id
                '''


    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(base_data).createOrReplaceTempView("base_data")
    spark.sql(base_data_1).createOrReplaceTempView("base_data_1")
    spark.sql(insert_sql_1).createOrReplaceTempView("insert_sql_1")
    spark.sql(base_data_2).createOrReplaceTempView("base_data_2")
    spark.sql(insert_sql_2).createOrReplaceTempView("insert_sql_2")
    spark.sql(base_data_3_1).createOrReplaceTempView("base_data_3_1")
    spark.sql(insert_sql_3_1).createOrReplaceTempView("insert_sql_3_1")
    spark.sql(base_data_4_1).createOrReplaceTempView("base_data_4_1")
    spark.sql(insert_sql_4_1).createOrReplaceTempView("insert_sql_4_1")
    spark.sql(base_data_5_1).createOrReplaceTempView("base_data_5_1")
    spark.sql(insert_sql_5_1).createOrReplaceTempView("insert_sql_5_1")

    spark.sql(f'''
        insert overwrite table {target_table} partition(ds)
        select *,current_date,'{curr_month}' from insert_sql_5_1
            union all 

        select *,current_date,'{curr_month}' from insert_sql_4_1
            union all 

        select *,current_date,'{curr_month}' from insert_sql_3_1
            union all 

        select *,current_date,'{curr_month}' from insert_sql_2
            union all 
        select *,current_date,'{curr_month}' from insert_sql_1
        ''')


if __name__ == '__main__':
    main()

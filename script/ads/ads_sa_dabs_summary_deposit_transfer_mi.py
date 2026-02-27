#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sas_dabs_client_deposit_transfer_mi.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sahm dabs项目--email
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2022-11-11
# Data Source           : ads_sas_dabs_client_deposit_transfer_mi
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sas_dabs_summary_deposit_transfer_mi").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    #start_date = '2022-09-28'
    t_target = 'ads_sas_dabs_summary_deposit_transfer_mi'
    t_sourse = 'ads_sas_dabs_client_deposit_transfer_mi'
    #时间获取表:
    t_dim_trade = 'dim_sa_pub_trade_date_df'

    #每月最后一天
    month_ed_date = spark.read.table(f"{dim}.{t_dim_trade}").where(f"trade_date = '{start_date}'").first().month_ed_date
####===================================================================SQL==========================================================================================####

    sql_01 = f"""
                with WITH t as
                (
                	SELECT
                        explode(array('本月','环比上月')) AS week_time
                        ,currency AS exchange_type
                	FROM dwd.dwd_sas_agt_member_money_deposit_df
                	GROUP BY  currency
                ),t1 as(
                select
                	'本月' as month_time
                    ,region
                    ,sum(is_first_charge) as first_charge_psum
                    ,sum(is_charge_succ) as   charge_succ_psum
                    ,nvl(round(sum(is_charge_succ)/sum(is_first_charge),5),0) as charge_succ_prate
                    ,sum(first_charge_num) as first_charge_sum
                    ,sum(charge_succ_num) as charge_succ_sum
                    ,nvl(round(sum(charge_succ_num)/sum(first_charge_num),5),0) as   charge_succ_rate
                    ,nvl(sum(case when is_charge_succ=0 then first_charge_num else 0 end )/(sum(is_first_charge)-sum(is_charge_succ)),0) as  charge_fail_avg
                    ,nvl(sum(case when is_charge_succ=1 then first_charge_num else 0 end)/sum(is_charge_succ),0) as  charge_succ_avg
                from {ads}.{t_sourse}
                where month=date_format('{start_date}','yyyy-MM')
                GROUP BY  exchange_type
                ),t2 as (
                select
                	'上月' as month_time
                    ,region
                    ,sum(is_first_charge) as first_charge_psum
                    ,sum(is_charge_succ) as   charge_succ_psum
                    ,nvl(round(sum(is_charge_succ)/sum(is_first_charge),5),0) as charge_succ_prate
                    ,sum(first_charge_num) as first_charge_sum
                    ,sum(charge_succ_num) as charge_succ_sum
                    ,nvl(round(sum(charge_succ_num)/sum(first_charge_num),5),0) as   charge_succ_rate
                    ,nvl(sum(case when is_charge_succ=0 then first_charge_num else 0 end )/(sum(is_first_charge)-sum(is_charge_succ)),0) as  charge_fail_avg
                    ,nvl(sum(case when is_charge_succ=1 then first_charge_num else 0 end)/sum(is_charge_succ),0) as  charge_succ_avg
                from {ads}.{t_sourse}
                where month=date_format(add_months('{start_date}',-1),'yyyy-MM')
                and region is not null
                group by region
                ),t3 as(
                SELECT  '环比上月'                                                                      AS month_time
                       ,a.exchange_type
                       ,(nvl(t1.first_charge_psum,0)-nvl(t2.first_charge_psum,0))/t2.first_charge_psum AS first_charge_psum
                       ,(nvl(t1.charge_succ_psum,0)-nvl(t2.charge_succ_psum,0))/t2.charge_succ_psum    AS charge_succ_psum
                       ,(nvl(t1.charge_succ_prate,0)-nvl(t2.charge_succ_prate,0))                      AS charge_succ_prate
                       ,(nvl(t1.first_charge_sum,0)-nvl(t2.first_charge_sum,0))/t2.first_charge_sum    AS first_charge_sum
                       ,(nvl(t1.charge_succ_sum,0)-nvl(t2.charge_succ_sum,0))/t2.charge_succ_sum       AS charge_succ_sum
                       ,(nvl(t1.charge_succ_rate,0)-nvl(t2.charge_succ_rate,0))                        AS charge_succ_rate
                       ,(nvl(t1.charge_fail_avg,0)-nvl(t2.charge_fail_avg,0))/t2.charge_fail_avg       AS charge_fail_avg
                       ,(nvl(t1.charge_succ_avg,0)-nvl(t2.charge_succ_avg,0))/t2.charge_succ_avg       AS charge_succ_avg
                FROM
                (
                	SELECT  exchange_type FROM t GROUP BY  exchange_type
                ) a
                LEFT JOIN t1
                ON a.exchange_type = t1.exchange_type
                LEFT JOIN t2
                ON a.exchange_type = t2.exchange_type
                )
                SELECT
                    t.month_time
                   ,t.exchange_type
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(100*round(t3.first_charge_psum,4) AS decimal(10,2)),'%')  ELSE nvl(t1.first_charge_psum,0) END AS first_charge_psum
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(100*round(t3.charge_succ_psum,4) AS decimal(10,2)),'%')  ELSE nvl(t1.charge_succ_psum,0) END AS charge_succ_psum
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(round(nvl(t3.charge_succ_prate,0),4)*100 AS decimal(10,2)),'%')  ELSE concat(cast(round(nvl(t1.charge_succ_prate,0),4)*100 AS decimal(10,2)),'%') END AS charge_succ_prate
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(100*round(t3.first_charge_sum,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.first_charge_sum,4),0) END AS first_charge_sum
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(100*round(t3.charge_succ_sum,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.charge_succ_sum,4),0) END AS charge_succ_sum
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(round(nvl(t3.charge_succ_rate,0),4)*100 AS decimal(10,2)),'%')  ELSE concat(cast(round(nvl(t1.charge_succ_rate,0),4)*100 AS decimal(10,2)),'%') END AS charge_succ_rate
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(100*round(t3.charge_fail_avg,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.charge_fail_avg,4),0) END AS charge_fail_avg
                   ,CASE WHEN t.month_time = '环比上月' THEN concat(cast(100*round(t3.charge_succ_avg,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.charge_succ_avg,4),0) END AS charge_succ_avg
            FROM t
            LEFT JOIN t1
            ON t.month_time = t1.month_time AND t.exchange_type = t1.exchange_type
            LEFT JOIN t3
            ON t.month_time = t3.month_time AND t.exchange_type = t3.exchange_type
    """

    insert_sql = f"""insert overwrite table {ads}.{t_target} partition(month)
                        SELECT
                            '{start_date}' as init_date
                            ,month_time
                            ,exchange_type
                            ,first_charge_psum
                            ,charge_succ_psum
                            ,charge_succ_prate
                            ,first_charge_sum
                            ,charge_succ_sum
                            ,charge_succ_rate
                            ,charge_fail_avg
                            ,charge_succ_avg
                            ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
                            ,date_format('{start_date}','yyyy-MM') as month
                            from temp_01
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    if start_date==month_ed_date:
    # 准备临时表
        spark.sql(sql_01).createOrReplaceTempView("temp_01")
    # insert
        spark.sql(insert_sql)
    else:
        print(f"{start_date}非月结束日,pass")

if __name__ == '__main__':
    main()

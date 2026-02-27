#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : ads.ads_sas_dabs_summary_deposit_transfer_wi 同步脚本
# 程序版本 : V1.00
# 功能描述 : ads层开发脚本
# 执行命令 :
# 参数描述 :
# @Author ：byron.wu
# @time   : 2022-11-11
# 数据来源 : "${source_table}"
#**************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sas_dabs_summary_deposit_transfer_wi").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    #start_date = '2022-09-28'
    t_target = 'ads_sas_dabs_summary_deposit_transfer_wi'
    t_sourse = 'ads_sas_dabs_client_deposit_transfer_wi'
    #时间获取表:
    t_dim_trade = 'dim_sa_pub_trade_date_df'
    #周开始&结束日期获取
    week_st_date = spark.read.table(f"{dim}.{t_dim_trade}").where(f"trade_date = '{start_date}'").first().week_st_date
    week_ed_date = spark.read.table(f"{dim}.{t_dim_trade}").where(f"trade_date = '{start_date}'").first().week_ed_date
####===================================================================SQL==========================================================================================####

    sql_01 = f"""
            WITH t as
            (
            	SELECT
                        explode(array('本月','环比上月')) AS week_time
                        ,currency AS exchange_type
                	FROM dwd.dwd_sas_agt_member_money_deposit_df
                	GROUP BY  currency
            ), t1 as(
            SELECT  '本周'                                                                                                           AS week_time
                   ,exchange_type
                   ,SUM(is_first_charge)                                                                                           AS first_charge_psum
                   ,SUM(is_charge_succ)                                                                                            AS charge_succ_psum
                   ,nvl(round(SUM(is_charge_succ)/SUM(is_first_charge),5),0)                                                       AS charge_succ_prate
                   ,SUM(first_charge_num)                                                                                          AS first_charge_sum
                   ,SUM(charge_succ_num)                                                                                           AS charge_succ_sum
                   ,nvl(round(SUM(charge_succ_num)/SUM(first_charge_num),5),0)                                                     AS charge_succ_rate
                   ,SUM(case WHEN is_charge_succ = 0 THEN first_charge_num else 0 end )/(SUM(is_first_charge)-SUM(is_charge_succ)) AS charge_fail_avg
                   ,SUM(case WHEN is_charge_succ = 1 THEN first_charge_num else 0 end)/SUM(is_charge_succ)                         AS charge_succ_avg
            FROM {ads}.{t_sourse}
            WHERE week = concat(date_format('{week_st_date}', 'yyyyMMdd'), '-', date_format('{week_ed_date}', 'yyyyMMdd'))
            and exchange_type is not null
            GROUP BY  exchange_type
            ),t2 AS(
            SELECT  '上周'                                                                                                           AS week_time
                   ,exchange_type
                   ,SUM(is_first_charge)                                                                                           AS first_charge_psum
                   ,SUM(is_charge_succ)                                                                                            AS charge_succ_psum
                   ,nvl(round(SUM(is_charge_succ)/SUM(is_first_charge),5),0)                                                       AS charge_succ_prate
                   ,SUM(first_charge_num)                                                                                          AS first_charge_sum
                   ,SUM(charge_succ_num)                                                                                           AS charge_succ_sum
                   ,nvl(round(SUM(charge_succ_num)/SUM(first_charge_num),5),0)                                                     AS charge_succ_rate
                   ,SUM(case WHEN is_charge_succ = 0 THEN first_charge_num else 0 end )/(SUM(is_first_charge)-SUM(is_charge_succ)) AS charge_fail_avg
                   ,SUM(case WHEN is_charge_succ = 1 THEN first_charge_num else 0 end)/SUM(is_charge_succ)                         AS charge_succ_avg
            FROM {ads}.{t_sourse}
            WHERE week = concat(date_format(date_sub('{week_st_date}', 7), 'yyyyMMdd'), '-', date_format(date_sub('{week_ed_date}', 7), 'yyyyMMdd'))
            and exchange_type is not null
            GROUP BY  exchange_type
            ), t3 as(
            SELECT  '环比上周'                                                                         AS week_time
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
            SELECT  t.week_time
                   ,t.exchange_type
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(100*round(t3.first_charge_psum,4) AS decimal(10,2)),'%')  ELSE nvl(t1.first_charge_psum,0) END AS first_charge_psum
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(100*round(t3.charge_succ_psum,4) AS decimal(10,2)),'%')  ELSE nvl(t1.charge_succ_psum,0) END AS charge_succ_psum
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(round(nvl(t3.charge_succ_prate,0),4)*100 AS decimal(10,2)),'%')  ELSE concat(cast(round(nvl(t1.charge_succ_prate,0),4)*100 AS decimal(10,2)),'%') END AS charge_succ_prate
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(100*round(t3.first_charge_sum,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.first_charge_sum,4),0) END AS first_charge_sum
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(100*round(t3.charge_succ_sum,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.charge_succ_sum,4),0) END AS charge_succ_sum
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(round(nvl(t3.charge_succ_rate,0),4)*100 AS decimal(10,2)),'%')  ELSE concat(cast(round(nvl(t1.charge_succ_rate,0),4)*100 AS decimal(10,2)),'%') END AS charge_succ_rate
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(100*round(t3.charge_fail_avg,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.charge_fail_avg,4),0) END AS charge_fail_avg
                   ,CASE WHEN t.week_time = '环比上周' THEN concat(cast(100*round(t3.charge_succ_avg,4) AS decimal(10,2)),'%')  ELSE nvl(round(t1.charge_succ_avg,4),0) END AS charge_succ_avg
            FROM t
            LEFT JOIN t1
            ON t.week_time = t1.week_time AND t.exchange_type = t1.exchange_type
            LEFT JOIN t3
            ON t.week_time = t3.week_time AND t.exchange_type = t3.exchange_type
    """
    insert_sql = f"""
            insert overwrite table {ads}.{t_target} partition(week)
            SELECT
                '{start_date}' as init_date
                ,week_time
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
                ,concat(date_format('{week_st_date}','yyyyMMdd'),'-',date_format('{week_ed_date}','yyyyMMdd')) as week
            from temp_01
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    #周结束日跑数
    if start_date==week_ed_date:
    # 准备临时表
        spark.sql(sql_01).createOrReplaceTempView("temp_01")
    # insert
        spark.sql(insert_sql)
    else:
        print(start_date+"非周结束日,pass")
if __name__ == '__main__':
    main()

#!/usr/bin/python
# -*- coding: utf-8 -*-
# **************************************************************************************************
# Program Name          : ads_sas_dabs_client_deposit_transfer_wi.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sahm dabs项目
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2022-11-11
# Data Source           : dwd_sas_agt_member_money_deposit_df,dws_sas_pub_user_first_data_df,dws_sas_pty_user_info_df,dim_sa_pub_trade_date_df
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_dabs_client_deposit_transfer_wi").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    #start_date = '2022-09-28'
    t_target = 'ads_sa_dabs_client_deposit_transfer_wi'
    #用户发起入金记录表
    t_dwd_charge_table = 'dwd_sas_agt_member_money_deposit_df'
    t_dws_first_table = 'dws_sas_pub_user_first_data_df'
    t_dws_channel_table = 'dws_sas_pty_user_info_df'

    #时间获取表:
    t_dim_trade = 'dim_sa_pub_trade_date_df'

    week_st_date = spark.read.table(f"{dim}.{t_dim_trade}").where(f"trade_date = '{start_date}'").first().week_st_date
    week_ed_date = spark.read.table(f"{dim}.{t_dim_trade}").where(f"trade_date = '{start_date}'").first().week_ed_date
####===================================================================SQL==========================================================================================####

    sql_01 = f"""
        with t1 as(
            select
            	a.member_id
            	,a.currency as exchange_type
            	,a.status
            from(
                SELECT  a.member_id
                       ,a.currency
                       ,a.created_date
                       ,a.end_date
                       ,a.status
                       ,b.charge_date
                FROM
                (
                	SELECT  member_id
                	       ,currency     -- 币种
                	       ,created_date -- 发起时间
                	       ,end_date -- 完成处理时间
                	       ,status
                	FROM {dwd}.{t_dwd_charge_table}
                	WHERE substr(created_date, 1, 10) BETWEEN '{week_st_date}' AND '{week_ed_date}'
                ) a
                LEFT JOIN
                (
                	SELECT  member_id
                	       ,MIN(end_date) AS charge_date -- 周期内入金成功时间
                	FROM {dwd}.{t_dwd_charge_table}
                	WHERE status = 2
                	AND substr(created_date, 1, 10) BETWEEN '{week_st_date}' AND '{week_ed_date}'
                	group by member_id
                ) b
                ON a.member_id = b.member_id
            ) a
            left join  {dws}.{t_dws_first_table}  b    -- 获取首入金时间
            on a.member_id=b.member_id
            where unix_timestamp(nvl(substr(nvl(a.end_date,'1970-01-01'),1,10),'1970-01-01'),'yyyy-MM-dd')<=unix_timestamp(nvl(b.deposit_date,'9999-12-31'),'yyyy-MM-dd')   -- 用户首入金日期前发起的入金尝试行为
            and nvl(a.end_date,'1970-01-01 00:00:00')<=nvl(a.charge_date,'9999-12-31 23:59:59')   -- 同一天成功多次入金的数据,时间最早为首入金时间。该时间点后数据过滤
        ),t2 as (
            select
        		t1.member_id
        		,t1.exchange_type
            	,1 as first_pnum
        		,sum(1) as first_num
        	 from t1
             group by t1.member_id,t1.exchange_type
        ),t3 as (
            select
        		t1.member_id
        		,t1.exchange_type
            	,1 as first_succ_pnum
            	,1 as first_succ_num
        	 from t1 where t1.status=2      -- 0:待处理;1:处理中;2:已到账;3:已退款
             group by t1.member_id,t1.exchange_type
        )
        select
            	t2.member_id
            	,t2.exchange_type
                ,b.attribution_channel
            	,b.attribution_channel_name
            	,sum(t2.first_pnum) as is_first_charge
            	,sum(t2.first_num) as first_charge_num
                ,sum(nvl(t3.first_succ_pnum,0)) as is_charge_succ
            	,sum(nvl(t3.first_succ_num,0)) as charge_succ_num
            from t2
            left join t3 on t2.member_id=t3.member_id
            left join {dws}.{t_dws_channel_table} b on t2.member_id=b.member_id
            group by t2.member_id
            	    ,t2.exchange_type
                    ,b.attribution_channel
            	    ,b.attribution_channel_name
    """

    insert_sql = f"""insert overwrite table {ads}.{t_target} partition(week)
                        select
            	            '{start_date}'
                            ,t.member_id
            	            ,t.exchange_type
                            ,t.attribution_channel
            	            ,t.attribution_channel_name
            	            ,t.is_first_charge
            	            ,t.first_charge_num
                            ,t.is_charge_succ
            	            ,t.charge_succ_num
                            ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
                            ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
                            ,concat(date_format('{week_st_date}','yyyyMMdd'),'-',date_format('{week_ed_date}','yyyyMMdd')) as  week
                        from temp_01 t
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    if start_date==week_ed_date:
    # 准备临时表
        spark.sql(sql_01).createOrReplaceTempView("temp_01")
    # insert
        spark.sql(insert_sql)
    else:
        print(start_date+"非周结束日,pass")

if __name__ == '__main__':
    main()

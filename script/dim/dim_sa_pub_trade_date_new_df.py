#!/usr/bin/python
# -*- coding: utf-8 -*-
## **************************************************************************
# ** Program Name          : dim_sa_pub_trade_date_new_df.py
# ** Program Version       : V1.0.0
# ** Function Description  : dim层开发脚本
# ** Business Description  : 日历表
# ** Parameter Description :
# ** Execution Frequency   : day
# ** Author                : lin.geng
# ** Create Date           : 2025-06-23
# ** Data Source           :
# ** Log                   :
## **************************************************************************

from pyspark.sql import SparkSession
import sys


def main():
    last_date = str(sys.argv[1])
    ods_orionbroker_trading_calendar_date_df = 'sahm_ods.ods_ksa_orionbroker_trading_calendar_date_df'
    ods_orionbroker_trading_calendar_date_api_df = 'sahm_ods.ods_ksa_orionbroker_trading_calendar_date_api_df'
    target_table = 'sahm_dim.dim_sa_pub_trade_date_new_df'

    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # 确保输出的日期字段为yyyy-MM-dd 或 yyyy-MM-dd HH:mm:ss

    date_sql = f"""
        select
            natural_date,
            trading_calendar_type,
            if(trading_day_type in (1,2), 1, 0) as trading_day,
            if(settlement_day_type = 3, 1, 0) as settlement_day
        from {ods_orionbroker_trading_calendar_date_df} t    
        where t.ds = '{last_date}'
    """

    api_date_sql = f"""   
        select 
            t1.natural_date,
            t1.trading_calendar_type,
            t1.trading_day,
            t1.settlement_day
        from {ods_orionbroker_trading_calendar_date_api_df} t1 
        left join tmp_date_info t2
        on t1.natural_date = t2.natural_date
        and t1.trading_calendar_type = t2.trading_calendar_type
        where t1.ds = '{last_date}'
        and nvl(t2.natural_date,'') = ''
    """

    insert_sql = f"""
        insert overwrite table {target_table}
        select 
            from_unixtime(unix_timestamp(cast(t.natural_date as string),'yyyyMMdd'),'yyyy-MM-dd') as trade_date,
            0 as hk_trade_status,
            0 as hk_settle_status,
            max(case when t.trading_calendar_type = 2 then trading_day else 0 end) as us_trade_status,
            max(case when t.trading_calendar_type = 2 then settlement_day else 0 end) as us_settle_status,
            max(case when t.trading_calendar_type = 1 then trading_day else 0 end) as sa_trade_status,
            max(case when t.trading_calendar_type = 1 then settlement_day else 0 end) as sa_settle_status,
            max(case when t.trading_calendar_type = 3 then trading_day else 0 end) as fund_trade_status,
            weekofyear(from_unixtime(unix_timestamp(cast(t.natural_date as string),'yyyyMMdd'),'yyyy-MM-dd')) weeknum,
            date_add(next_day(from_unixtime(unix_timestamp(cast(t.natural_date as string),'yyyyMMdd'),'yyyy-MM-dd'),'MO'),-8) week_st_date,
            date_add(next_day(from_unixtime(unix_timestamp(cast(t.natural_date as string),'yyyyMMdd'),'yyyy-MM-dd'),'MO'),-2) week_ed_date,
            trunc(from_unixtime(unix_timestamp(cast(t.natural_date as string),'yyyyMMdd'),'yyyy-MM-dd'),'MM') month_st_date,
            last_day(from_unixtime(unix_timestamp(cast(t.natural_date as string),'yyyyMMdd'),'yyyy-MM-dd')) month_ed_date,
            current_date as created_date,    
            current_date as updated_date
        from (
            select
                natural_date,
                trading_calendar_type,
                trading_day,
                settlement_day
            from tmp_date_info
            
            union all
            
            select
                natural_date,
                trading_calendar_type,
                trading_day,
                settlement_day
            from tmp_api_date_info
        ) t
        group by t.natural_date
    """

    spark.sql(date_sql).createOrReplaceTempView("tmp_date_info")
    spark.sql(api_date_sql).createOrReplaceTempView("tmp_api_date_info")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()

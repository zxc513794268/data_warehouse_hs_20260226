#!/usr/bin/python
# -*- coding: utf-8 -*-
## **************************************************************************
# ** Program Name          : dws_sas_var_stock_price_inf_di.py
# ** Program Version       : V1.0.0
# ** Function Description  : dws层开发脚本
# ** Business Description  : 股票价格信息表
# ** Parameter Description :
# ** Execution Frequency   : day
# ** Author                : @phil
# ** Create Date           : 2023-03-08
# ** Data Source           : dwd_sas_var_us_hq_day_data_di,dwd_mas_var_us_otc_hq_day_data_di,dim_sa_pub_stock_basic_inf_df
#                            dim_sa_pub_trade_date_df, dwd_sas_trd_trade_view_for_app_di
# ** Log                   :
## **************************************************************************


from pyspark.sql import SparkSession
import sys
import datetime


def get_us_trade_date(spark, date):
    """获取美股行情分区日期"""
    trade_date_df = spark.sql(f"""
        SELECT  date_format(date_add(trade_date,1),'yyyy-MM-dd') AS us_trade_date
        FROM
        (
            SELECT  ds
                   ,trade_date
                   ,dense_rank() over(order by ds DESC) AS rn
            FROM
            (
                SELECT  ds
                       ,trade_date
                FROM sahm_dwd.dwd_sas_trd_trade_view_for_app_di
                WHERE ds BETWEEN date_format(date_sub('{date}', 10), 'yyyy-MM-dd') AND '{date}'
                AND exchange_type = 'P'
                GROUP BY  ds
                         ,trade_date
            )
        )
        WHERE rn = 1
        GROUP BY  trade_date;
    """)

    us_trade_date = trade_date_df.first().us_trade_date
    if trade_date_df.count() != 1:
        raise Exception('美股交易日获取错误!')
    else:
        return us_trade_date


def get_sa_trade_date(spark, date):
    """获取沙股行情分区日期"""
    trade_date_df = spark.sql(f"""
        SELECT  max(trade_date) as sa_trade_date
        FROM sahm_dim.dim_sa_pub_trade_date_df
        WHERE trade_date BETWEEN date_format(date_sub('{date}', 10), 'yyyy-MM-dd') AND '{date}'
        and sa_trade_status = 1;
    """)

    sa_trade_date = trade_date_df.first().sa_trade_date
    if trade_date_df.count() != 1:
        raise Exception('沙股交易日获取错误!')
    else:
        return sa_trade_date


def convert_code_hq2bss(s):
    # 新的正股代码（含空格6位）+到期日(6位）+ 期权类型（C或者P）+ 执行价（8位）

    # 期权类型在字符串的索引位置
    option_type_index = s.rindex('C') if s.rfind('C') >= s.rfind('P') else s.rindex('P')

    # 拿出行情股票代码
    stock_code = s[0: option_type_index - 6]

    # 处理股票代码,新的正股代码6位,不足的在右侧填充' '
    new_stock_code = stock_code.ljust(6, ' ')

    # 处理行情行权价
    strike_price = s[option_type_index + 1:][:-1].rjust(8, '0')

    # 到期日 + 期权类型
    mid_str = s[option_type_index - 6: option_type_index + 1]

    if len(new_stock_code + mid_str + strike_price) != 21:
        raise Exception(f"hq code: {s} convert failed!")
    else:
        return new_stock_code + mid_str + strike_price


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_var_stock_price_inf_di").enableHiveSupport().getOrCreate()

    spark.udf.register("convert_code_hq2bss", convert_code_hq2bss)

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    last_date = str(sys.argv[1])
    two_last_date = (datetime.datetime.strptime(last_date, "%Y-%m-%d") - datetime.timedelta(days=1)).strftime(
        "%Y-%m-%d")
    dwd = 'sahm_dwd'
    dim = 'sahm_dim'
    dws = 'sahm_dws'
    dws_sas_var_stock_price_inf_di = 'dws_sas_var_stock_price_inf_di'
    dwd_sas_var_sa_hq_day_data_di = 'dwd_sas_var_sa_hq_day_data_di'
    dwd_sas_var_us_hq_day_data_di = 'dwd_sas_var_us_hq_day_data_di'
    dwd_sas_var_us_otc_hq_day_data_di = 'dwd_sas_var_us_otc_hq_day_data_di'
    dwd_sas_var_us_option_hq_day_data_di = 'dwd_sas_var_us_option_hq_day_data_di'
    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'

    # 获取沙美股行情数据分区
    us_trade_date = get_us_trade_date(spark, last_date)
    sa_trade_date = get_sa_trade_date(spark, last_date)

    # 整合所有市场行情数据
    all_hq_price = f"""
    SELECT  from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') AS trade_date
           ,substring_index(stock_code,'.',1) stock_code
           ,close                                                             AS last_price
           ,data_type
           ,open
           ,high
           ,low
           ,pre_close
           ,volume
           ,turnover
           ,created_date
           ,'SA'                                                              AS exchange_type
           ,id
    FROM {dwd}.{dwd_sas_var_sa_hq_day_data_di}
    WHERE ds = '{sa_trade_date}'
    AND instr(stock_code, '.B') = 0 
    UNION ALL
    SELECT  from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') AS trade_date
           ,stock_code
           ,close                                                             AS last_price
           ,null                                                              AS data_type
           ,open
           ,high
           ,low
           ,pre_close
           ,volume
           ,turnover
           ,created_date
           ,'P'                                                               AS exchange_type
           ,id
    FROM {dwd}.{dwd_sas_var_us_hq_day_data_di}
    WHERE ds = '{us_trade_date}' 
    UNION ALL
    SELECT  from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') AS trade_date
           ,stock_code
           ,close                                                             AS last_price
           ,null                                                              AS data_type
           ,open
           ,high
           ,low
           ,pre_close
           ,volume
           ,turnover
           ,created_date
           ,'P'                                                               AS exchange_type
           ,id
    FROM {dwd}.{dwd_sas_var_us_otc_hq_day_data_di} -- OTC行情数据 
    WHERE ds = '{us_trade_date}' 
    UNION ALL
    SELECT  from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') AS trade_date
           ,convert_code_hq2bss(stock_code)                                   AS stock_code
           ,close                                                             AS last_price
           ,null                                                              AS data_type
           ,open
           ,high
           ,low
           ,pre_close
           ,volume
           ,turnover
           ,created_date
           ,'P'                                                               AS exchange_type
           ,id
    FROM {dwd}.{dwd_sas_var_us_option_hq_day_data_di} -- 期权行情数据 
    WHERE ds = '{us_trade_date}';
    """

    # 拿出当前最新股票行情记录
    last_stock_price_info = f"""
    SELECT  trade_date
           ,market_type
           ,stock_code
           ,last_price
           ,data_type
           ,open
           ,high
           ,low
           ,pre_close
           ,volume
           ,turnover
    FROM
    (
        SELECT  market_type
               ,stock_code
               ,trade_date
               ,last_price
               ,data_type
               ,open
               ,high
               ,low
               ,pre_close
               ,volume
               ,turnover
               ,ROW_NUMBER() over(PARTITION BY market_type,stock_code ORDER BY created_date DESC, id DESC) AS rn
        FROM
        (
            SELECT  trade_date
                   ,exchange_type AS market_type
                   ,stock_code
                   ,last_price
                   ,data_type
                   ,open
                   ,high
                   ,low
                   ,pre_close
                   ,volume
                   ,turnover
                   ,created_date
                   ,id
            FROM all_hq_price
            UNION ALL
            SELECT  trade_date
                   ,market_type
                   ,stock_code
                   ,last_price
                   ,data_type
                   ,open
                   ,high
                   ,low
                   ,pre_close
                   ,volume
                   ,turnover
                   ,null AS created_date
                   ,null AS id
            FROM {dws}.{dws_sas_var_stock_price_inf_di}
            WHERE ds = '{two_last_date}' 
        ) 
    )
    WHERE rn = 1;
    """

    # 关联股票信息插入主表
    insert_sql = f'''
    INSERT OVERWRITE TABLE {dws}.{dws_sas_var_stock_price_inf_di} partition(ds)
    SELECT  '{last_date}'       AS init_date
           ,p.trade_date
           ,p.market_type
           ,'-1'                AS currency
           ,p.stock_code
           ,''                  AS stock_code_2
           ,b.stock_name
           ,b.stock_name_en
           ,p.last_price
           ,p.data_type
           ,p.open
           ,p.high
           ,p.low
           ,p.pre_close
           ,p.volume
           ,p.turnover
           ,current_timestamp() AS created_time
           ,'{last_date}'       AS ds
    FROM last_stock_price_info p
    LEFT JOIN
    (
        SELECT  exchange_type
               ,stock_code
               ,stock_name
               ,stock_name_en
        FROM {dim}.{dim_sa_pub_stock_basic_inf_df}
        WHERE ds = '{last_date}' 
    ) b
    ON p.market_type = b.exchange_type AND p.stock_code = b.stock_code;
    '''

    ####==========================================================================Code======================================================================================================####

    # Create temporary view
    spark.sql(all_hq_price).createOrReplaceTempView("all_hq_price")
    spark.sql(last_stock_price_info).createOrReplaceTempView("last_stock_price_info")

    # 插入主表
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)

    # 规则校验
    check_rule(spark, last_date)


def check_rule(spark, last_date):
    price_cnt_ratio = f"""
    SELECT  count_if(last_price is null or last_price = 0) / COUNT(1) AS price_cnt_ratio
    FROM sahm_dws.dws_sas_var_stock_price_inf_di
    WHERE ds = '{last_date}'
    """

    price_cnt_ratio = spark.sql(price_cnt_ratio).first().price_cnt_ratio
    if price_cnt_ratio >= 0.0001:
        raise Exception(f"{last_date}当日股票价格为0为空比率超过0.01%!")


if __name__ == '__main__':
    main()

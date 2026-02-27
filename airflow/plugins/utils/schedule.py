"""
@author:   junpeng.quan
@time:     2023/12/25 19:02
@version:  1.0.0
@desc:     用来将邮件公用的调度周期方法抽出,可重复利用
@modify:
"""
from datetime import datetime
from airflow.hooks.hive_hooks import HiveServer2Hook


def check_schedule_day(date, period, days):
    """
    :param date: 日期
    :param day: 每月几号运行
    :return: boolean
    """

    if isinstance(days, list):
        dates = days
    else:
        dates = [days]
    if period == 'month':
        return datetime.strptime(date, '%Y-%m-%d').day in dates
    elif period == 'week':
        return datetime.strptime(date, '%Y-%m-%d').isoweekday() in dates
    else:
        return False


def check_trade_status(date, col_name):
    sql = f"""
    SELECT  MAX(trade_date) AS trade_date
    FROM sahm_dim.dim_sa_pub_trade_date_df
    WHERE trade_date <= '{date}'
    AND {col_name} >= 1
    """
    hook = HiveServer2Hook(hiveserver2_conn_id='hive_server_ro')
    result = hook.get_results(sql)
    if result['data'][0][0] == date:
        print(f"{date}当天为交易日!")
        return True
    else:
        print(f"{date}当天为非交易日!")
        return False


def check_first_settle_status(date, condition):
    sql = f"""
    SELECT  least(MIN(if(us_settle_status = 1,trade_date,null)),MIN(if(sa_settle_status = 1,trade_date,null))) AS trade_date
    FROM sahm_dim.dim_sa_pub_trade_date_df
    WHERE {condition}
    """
    hook = HiveServer2Hook(hiveserver2_conn_id='hive_server_ro')
    result = hook.get_results(sql)
    if result['data'][0][0] == date:
        print(f"{date}当天清算数据已完整!")
        return True
    else:
        print(f"{date}当天清算数据未完整!")
        return False

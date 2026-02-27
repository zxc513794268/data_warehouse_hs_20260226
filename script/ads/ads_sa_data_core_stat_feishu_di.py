import enum
import re
from datetime import datetime

from dateutil.relativedelta import relativedelta
from jinja2 import FileSystemLoader, Template
import requests
import time
import hmac
import hashlib
import base64
import logging
import sys
from pymysql.cursors import Cursor
from pymysql.connections import Connection
import pymysql
from pyspark.sql import SparkSession

mysql_conn: Connection
mysql_cursor: Cursor
sr_conn: Connection
sr_cursor: Cursor
execution_date: str
first_date: str
last_us_trade_date: str
is_us_trade_date: bool
is_sa_trade_date: bool
is_sa_trade_date_last_us: bool
day_of_week: int
day_of_week_cn: str
send_last_month_bool: bool = False

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("root")

income_sql = '''
WITH exchange_data AS (
                      SELECT
                          balance_log_date
                        , origin_currency
                        , dest_currency
                        , rate
                        , calculate_method
                      FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
                      WHERE exchange_rate_type = 2
                        AND balance_log_date >= '{{start_date}}'
                        AND balance_log_date <= '{{end_date}}')
   , income_data_member AS (
                      SELECT
                          ic.trade_date
                        , ic.member_id
                        , ic.exchange_type
                        , ic.money_type
                        , ic.total_income
                        , ic.trade_fare0_other
                        , ic.trade_farex_other
                        , ic.short_penalty
                        , ic.penalty
                        , hk.is_first_reg
                        , hk.is_first_open
                        , hk.is_first_assets
                      FROM (
                           SELECT
                               trade_date
                             , member_id
                             , exchange_type
                             , money_type
                             --, total_income
                             ,(case when money_type = 'SAR' then total_income_act_sa 
                                    when money_type = 'USD' then coalesce(total_income_act_us_stock,0) + coalesce(total_income_act_us_option,0) + coalesce(penalty,0) + coalesce(short_penalty,0)
                                    else 0 
                                end
                            ) as total_income
                             , trade_fare0_other
                             , trade_farex_other
                             , short_penalty
                             , penalty
                           FROM sahm_ads.ads_sa_data_client_income_data_member_di
                           WHERE trade_date >= '{{start_date}}'
                             AND trade_date <= '{{end_date}}') ic
                               LEFT JOIN (
                                         SELECT
                                             member_id
                                           , MAX(is_first_reg)    AS is_first_reg
                                           , MAX(is_first_open)   AS is_first_open
                                           , MAX(is_first_assets) AS is_first_assets
                                           , MAX(is_assets)       AS is_assets
                                         FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                                         WHERE init_date >= '{{start_date}}'
                                           AND init_date <= '{{end_date}}'
                                         GROUP BY member_id) hk
                                         ON ic.member_id = hk.member_id)
   , sa_income_data AS (
                      SELECT
                          trade_date AS init_date
                        , exchange_type
                        , money_type
                        , member_id
                        , is_first_reg
                        , is_first_open
                        , is_first_assets
                        , total_income
                      FROM income_data_member
                      WHERE exchange_type = 'SA'
                        AND trade_date >= '{{start_date}}'
                        AND trade_date <= '{{end_date}}')
   , us_income_data AS (
                      SELECT
                          trade_date                              AS init_date
                        , exchange_type
                        , money_type
                        , member_id
                        , is_first_reg
                        , is_first_open
                        , is_first_assets
                        , total_income
                        , (trade_fare0_other + trade_farex_other) AS options
                        , short_penalty
                        , penalty
                      FROM income_data_member
                      WHERE exchange_type = 'P'
                        AND trade_date >= '{{start_date}}'
                        AND trade_date <= '{{end_date}}')
   , assets_num_data AS (
                      SELECT
                          COUNT(DISTINCT IF(is_assets = 1, member_id, NULL)) AS assets_num_total
                      FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                      WHERE init_date >= '{{start_date}}'
                        AND init_date <= '{{end_date}}')
   , added_assets_num_data
    AS (
                      SELECT
                          COUNT(DISTINCT (IF(is_first_reg = 1 AND is_first_open = 1 AND is_first_assets = 1, member_id, NULL))) AS added_assets_num_total
                      FROM (
                           SELECT
                               member_id
                             , MAX(is_first_reg)    AS is_first_reg
                             , MAX(is_first_open)   AS is_first_open
                             , MAX(is_first_assets) AS is_first_assets
                           FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                           WHERE init_date >= '{{start_date}}'
                             AND init_date <= '{{end_date}}'
                           GROUP BY member_id) t1)
SELECT
    ROUND(sa_income, 1)                                                                   AS sa_income -- 沙股收入
  , IF(sa_income + us_income = 0, 0, ROUND(sa_income / (sa_income + us_income) * 100, 1)) AS sa_income_pct -- 沙股收入占比
  , ROUND(us_income, 1)                                                                   AS us_income -- 美股收入
  , IF(sa_income + us_income = 0, 0, ROUND(us_income / (sa_income + us_income) * 100, 1)) AS us_income_pct -- 美股收入占比
  , ROUND(sa_income + us_income, 1)                                                       AS total_income -- 总收入
  , IF(num.assets_num_total = 0, 0,
       ROUND((sa_income + us_income) / num.assets_num_total, 1))                          AS user_contribution_avg -- 入金用户贡献值
  , ROUND(us_penalty, 1)                                                                  AS us_penalty -- 美股融资利息

  , ROUND(added_sa_income, 1)                                                             AS added_sa_income -- 沙股收入-新增用户
  , IF(added_sa_income + added_us_income = 0, 0,
       ROUND(added_sa_income / (added_sa_income + added_us_income) * 100, 1))             AS added_sa_income_pct -- 沙股收入占比-新增用户
  , ROUND(added_us_income, 1)                                                             AS added_us_income -- 美股收入-新增用户
  , IF(added_sa_income + added_us_income = 0, 0,
       ROUND(added_us_income / (added_sa_income + added_us_income) * 100, 1))             AS added_us_income_pct -- 美股收入占比-新增用户
  , ROUND(added_sa_income + added_us_income, 1)                                           AS added_total_income -- 总收入-新增用户
  , IF(added_num.added_assets_num_total = 0, 0,
       ROUND((added_sa_income + added_us_income) / added_num.added_assets_num_total, 1))  AS added_user_contribution_avg -- 入金用户贡献值-新增用户
  , ROUND(added_us_penalty, 1)                                                            AS added_us_penalty -- 美股融资利息-新增用户
FROM (
     SELECT
         IF(sa.sa_income IS NULL, 0, sa.sa_income)               AS sa_income
       , IF(us.us_income IS NULL, 0, us.us_income)               AS us_income
       , IF(us.us_penalty IS NULL, 0, us.us_penalty)             AS us_penalty

       , IF(sa.added_sa_income IS NULL, 0, sa.added_sa_income)   AS added_sa_income
       , IF(us.added_us_income IS NULL, 0, us.added_us_income)   AS added_us_income
       , IF(us.added_us_penalty IS NULL, 0, us.added_us_penalty) AS added_us_penalty
     FROM (
          SELECT
              SUM(total_income)                            AS sa_income
            , SUM(`if`(is_first_reg = 1, total_income, 0)) AS added_sa_income -- 去掉  AND is_first_open = 1 AND is_first_assets = 1的判断
          FROM (
               SELECT
                   init_date
                 , exchange_type
                 , money_type
                 , is_first_reg
                 , is_first_open
                 , is_first_assets
                 , IF(sa.money_type = 'USD', total_income,
                      IF(rt.calculate_method = 1, total_income / rate, total_income * rt.rate)) AS total_income
               FROM sa_income_data sa
                        LEFT JOIN exchange_data rt
                                  ON sa.init_date = rt.balance_log_date AND sa.money_type = rt.origin_currency
                                      AND rt.dest_currency = 'USD') Tm) sa
              FULL OUTER JOIN
          (
          SELECT
              SUM(total_income)                                      AS us_income
            , SUM(COALESCE(short_penalty, 0) + COALESCE(penalty, 0)) AS us_penalty
            , SUM(IF(is_first_reg = 1, total_income, 0))             AS added_us_income -- 去掉  AND is_first_open = 1 AND is_first_assets = 1的判断
            , SUM(IF(is_first_reg = 1, COALESCE(short_penalty, 0) + COALESCE(penalty, 0),
                     0))                                             AS added_us_penalty-- 去掉  AND is_first_open = 1 AND is_first_assets = 1的判断
          FROM (
               SELECT
                   exchange_type
                 , money_type
                 , is_first_reg
                 , is_first_open
                 , is_first_assets
                 , IF(T3.money_type = 'USD', total_income,
                      IF(T4.calculate_method = 1, total_income / rate, total_income * T4.rate))                            AS total_income
                 , (IF(T3.money_type = 'USD', short_penalty,
                       IF(T4.calculate_method = 1, short_penalty / T4.rate, short_penalty * T4.rate)))                     AS short_penalty
                 , (IF(T3.money_type = 'USD', penalty, IF(T4.calculate_method = 1, penalty / T4.rate, penalty * T4.rate))) AS penalty
               FROM us_income_data T3
                        LEFT JOIN exchange_data T4
                                  ON
                                      T3.init_date = T4.balance_log_date AND T3.money_type = T4.origin_currency
                                          AND T4.dest_currency = 'USD') Tn) us
          ON 1 = 1) Tc
         FULL JOIN assets_num_data num
                   ON 1 = 1
         FULL JOIN added_assets_num_data added_num
                   ON 1 = 1;

'''
trade_sql = '''
WITH trade_data AS (
                   SELECT
                       trd.trade_date AS init_date
                     , trd.member_id
                     , hk.is_first_reg
                     , hk.is_first_open
                     , hk.is_first_assets
                     , trd.sa_member_id
                     , trd.us_member_id
                     , trd.trade_times
                     , trd.sa_trade_times
                     , trd.us_trade_times
                     , (CASE
                            WHEN rate.calculate_method IS NULL THEN
                                trade_balance
                            WHEN rate.calculate_method = 1     THEN
                                trade_balance / rate.rate
                                                               ELSE trade_balance * rate.rate
                        END)          AS trade_balance
                     , (CASE
                            WHEN rate.calculate_method IS NULL THEN
                                sa_trade_balance
                            WHEN rate.calculate_method = 1     THEN
                                sa_trade_balance / rate.rate
                                                               ELSE sa_trade_balance * rate.rate
                        END)          AS sa_trade_balance
                     , (CASE
                            WHEN rate.calculate_method IS NULL THEN
                                us_trade_balance
                            WHEN rate.calculate_method = 1     THEN
                                us_trade_balance / rate.rate
                                                               ELSE us_trade_balance * rate.rate
                        END)          AS us_trade_balance
                   FROM (
                        SELECT
                            trade_date
                          , exchange_type                              AS market
                          , money_type
                          , trade_cnt                                  AS trade_times
                          , trade_balance
                          , member_id
                          , IF(exchange_type = 'SA', trade_cnt, 0)     AS sa_trade_times
                          , IF(exchange_type = 'SA', trade_balance, 0) AS sa_trade_balance
                          , IF(exchange_type = 'SA', member_id, NULL)  AS sa_member_id
                          , IF(exchange_type = 'P', trade_cnt, 0)      AS us_trade_times
                          , IF(exchange_type = 'P', trade_balance, 0)  AS us_trade_balance
                          , IF(exchange_type = 'P', member_id, NULL)   AS us_member_id
                        FROM sahm_ads.view_ads_sa_data_client_trade_detail_data_di
                        WHERE trade_date >= '{{start_date}}'
                          AND trade_date <= '{{end_date}}') trd
                            LEFT JOIN (
                                      SELECT
                                          member_id
                                        , MAX(is_first_reg)    AS is_first_reg
                                        , MAX(is_first_open)   AS is_first_open
                                        , MAX(is_first_assets) AS is_first_assets
                                        , MAX(is_assets)       AS is_assets
                                      FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                                      WHERE init_date >= '{{start_date}}'
                                        AND init_date <= '{{end_date}}'
                                      GROUP BY member_id) hk
                                      ON trd.member_id = hk.member_id
                            LEFT JOIN
                                      (
                                      SELECT *
                                      FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
                                      WHERE exchange_rate_type = 2
                                        AND dest_currency = 'USD'
                                        AND balance_log_date >= '{{start_date}}'
                                        AND balance_log_date <= '{{end_date}}') rate
                                      ON trd.money_type = rate.origin_currency
                                          AND trd.trade_date = rate.balance_log_date)
   , assets_num_data AS (
                   SELECT
                       COUNT(DISTINCT IF(is_assets = 1, member_id, NULL)) AS assets_num_total
                   FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                   WHERE init_date >= '{{start_date}}'
                     AND init_date <= '{{end_date}}')
   , added_assets_num_data
    AS (
                   SELECT
                       COUNT(DISTINCT (IF(is_first_reg = 1 AND is_first_open = 1 AND is_first_assets = 1, member_id, NULL))) AS added_assets_num_total
                   FROM (
                        SELECT
                            member_id
                          , MAX(is_first_reg)    AS is_first_reg
                          , MAX(is_first_open)   AS is_first_open
                          , MAX(is_first_assets) AS is_first_assets
                        FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                        WHERE init_date >= '{{start_date}}'
                          AND init_date <= '{{end_date}}'
                        GROUP BY member_id) t1)
SELECT
    sa_trade_balance -- 交易金额-沙股
  , sa_trade_times -- 交易笔数-沙股
  , sa_trade_person_num -- 交易人数-沙股
  , IF(sa_trade_person_num = 0, 0, ROUND(sa_trade_balance / sa_trade_person_num, 1))         AS sa_trade_balance_avg -- 人均交易金额-沙股
  , IF(sa_trade_person_num = 0, 0, ROUND(sa_trade_times / sa_trade_person_num, 1))           AS sa_trade_times_avg -- 人均交易笔数-沙股
  , trade_balance -- 交易金额-总
  , trade_times -- 交易笔数-总
  , trade_person_num -- 交易人数-总
  , num.assets_num_total -- 入金人数-总
  , IF(trade_person_num = 0, 0, ROUND(trade_times / trade_person_num, 1))                    AS trade_times_avg -- 人均交易笔数-总
  , IF(trade_person_num = 0, 0, ROUND(trade_balance / trade_person_num, 1))                  AS trade_balance_avg -- 人均交易金额-总
  , ROUND(IF(num.assets_num_total = 0, 0, trade_person_num / num.assets_num_total * 100), 1) AS trade_convert_pct -- 交易转化率-总
  , us_trade_balance -- 交易金额-美股
  , us_trade_times -- 交易笔数-美股
  , us_trade_person_num -- 交易人数-美股
  , IF(us_trade_person_num = 0, 0, ROUND(us_trade_balance / us_trade_person_num, 1))         AS us_trade_balance_avg -- 人均交易金额-美股
  , IF(us_trade_person_num = 0, 0, ROUND(us_trade_times / us_trade_person_num, 1))           AS us_trade_times_avg -- 人均交易笔数-美股

  , added_trade_balance
  , added_trade_times
  , added_trade_person_num
  , added_num.added_assets_num_total
  , IF(added_trade_person_num = 0, 0, ROUND(added_trade_times / added_trade_person_num, 1))  AS added_trade_times_avg -- 人均交易笔数-新增
  , IF(added_trade_person_num = 0, 0,
       ROUND(added_trade_balance / added_trade_person_num, 1))                               AS added_trade_balance_avg -- 人均交易金额-新增
     , ROUND(IF(added_num.added_assets_num_total = 0, 0, trd.added_trade_person_num / added_num.added_assets_num_total * 100),
             1)                                                                                 AS added_trade_convert_pct -- 交易转化率-新增
FROM (
     SELECT
         COALESCE(ROUND(SUM(trade_balance), 2), 0)                          AS trade_balance
       , COALESCE(COUNT(DISTINCT member_id), 0)                             AS trade_person_num
       , COALESCE(SUM(trade_times), 0)                                      AS trade_times
       , COALESCE(ROUND(SUM(sa_trade_balance), 2), 0)                       AS sa_trade_balance
       , COALESCE(SUM(sa_trade_times), 0)                                   AS sa_trade_times
       , COALESCE(COUNT(DISTINCT sa_member_id), 0)                          AS sa_trade_person_num
       , COALESCE(ROUND(SUM(us_trade_balance), 2), 0)                       AS us_trade_balance
       , COALESCE(SUM(us_trade_times), 0)                                   AS us_trade_times
       , COALESCE(COUNT(DISTINCT us_member_id), 0)                          AS us_trade_person_num

       , COALESCE(ROUND(SUM(IF(is_first_reg = 1, trade_balance, 0)), 2), 0) AS added_trade_balance-- 去掉  AND is_first_open = 1 AND is_first_assets = 1的判断
       , COALESCE(SUM(IF(is_first_reg = 1, trade_times, 0)), 0)             AS added_trade_times -- 去掉  AND is_first_open = 1 AND is_first_assets = 1的判断
       , COALESCE(COUNT(DISTINCT IF(is_first_reg = 1, member_id, NULL)),
                  0)                                                        AS added_trade_person_num -- 去掉  AND is_first_open = 1 AND is_first_assets = 1的判断
     FROM trade_data) trd
         FULL JOIN assets_num_data num
                   ON 1 = 1
         FULL JOIN added_assets_num_data added_num
                   ON 1 = 1;

'''
huoke_sql = '''
SELECT reg_num
     , first_open_num
     , open_num
     , IF(reg_num = 0, 0, ROUND(open_num / reg_num * 100, 1))                               AS open_convert_pct
     , assets_num
     , IF(open_num = 0, 0, ROUND(assets_num / open_num * 100, 1))                         AS assets_convert_pct
     , ROUND(assets_balance, 1)                                                             AS assets_balance
     , IF(assets_num = 0, 0, ROUND(assets_balance / assets_num, 1))                         AS assets_balance_avg
     , first_assets_num
     , ROUND(first_assets_balance, 1)                                                       AS first_assets_balance     -- 首入金金额
     , IF(first_assets_num = 0, 0, ROUND(first_assets_balance / first_assets_num, 1))       AS first_assets_balance_avg -- 人均入金金额

     , added_open_num                                                                                                  
     , added_assets_num
     , ROUND(added_assets_balance_total, 2)                                                 AS added_assets_balance_total
     , IF(added_assets_num = 0, 0, ROUND(added_assets_balance_total / added_assets_num, 2)) AS added_assets_balance_avg
     , IF(reg_num = 0, 0, ROUND(added_open_num / reg_num * 100, 1))                         AS added_open_convert_pct
     , IF(added_open_num = 0, 0, ROUND(added_assets_num / added_open_num * 100, 1))         AS added_assets_convert_pct
FROM (SELECT COALESCE(reg_num, 0)                    AS reg_num
           , COALESCE(first_open_num, 0)             AS first_open_num
           , COALESCE(open_num, 0)                   AS open_num
           , COALESCE(assets_num, 0)                 AS assets_num
           , COALESCE(assets_balance, 0)             AS assets_balance
           , COALESCE(first_assets_num, 0)           AS first_assets_num
           , COALESCE(first_assets_balance, 0)       AS first_assets_balance
           , COALESCE(added_open_num, 0)             AS added_open_num
           , COALESCE(added_assets_num, 0)           AS added_assets_num
           , COALESCE(added_assets_balance_total, 0) AS added_assets_balance_total
      FROM (SELECT SUM(is_first_reg)                                                  AS reg_num              -- 注册人数
                 , SUM(is_first_open)                                                 AS first_open_num
                 , SUM(IF(is_sa_first_open = 1, is_sa_first_open, is_us_first_open))  AS open_num             -- 开户人数
                 , SUM(is_assets)                                                     AS assets_num           -- 入金人数
                 , SUM(assets_balance)                                                AS assets_balance       -- 入金金额
                 , SUM(is_first_assets)                                               AS first_assets_num     -- 首入金人数
                 , SUM(first_assets_balance)                                          AS first_assets_balance -- 首入金金额

                 , SUM(IF(is_first_reg = 1, is_first_open, 0))                        AS added_open_num
                 , SUM(IF(is_first_reg = 1 AND is_first_open = 1, is_assets, 0))      AS added_assets_num
                 , SUM(IF(is_first_reg = 1 AND is_first_open = 1, assets_balance, 0)) AS added_assets_balance_total
            FROM (SELECT MAX(is_first_reg)         AS is_first_reg
                       , MAX(is_first_open)        AS is_first_open
                       , MAX(is_sa_first_open)     AS is_sa_first_open
                       , MAX(is_us_first_open)     AS is_us_first_open
                       , MAX(is_assets)            AS is_assets
                       , MAX(is_first_assets)      AS is_first_assets
                       , SUM(first_assets_balance) AS first_assets_balance
                       , SUM(assets_balance)       AS assets_balance
                  FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                  WHERE init_date >= '{{start_date}}'
                    AND init_date <= '{{end_date}}'
                  GROUP BY member_id) Ta) Tb) Tc;
'''

loss_sql = """
    select
        day_loss_cnt,
        round(day_loss_amount, 1) as day_loss_balance,
        if(day_loss_cnt = 0, 0, round(day_loss_amount / day_loss_cnt, 1)) as day_loss_balance_avg,
        month_loss_cnt as mon_loss_cnt,
        round(month_loss_amount, 1) as mon_loss_balance,
        if(month_loss_cnt = 0, 0, round(month_loss_amount / month_loss_cnt, 1)) as mon_loss_balance_avg,
        add_day_loss_cnt,
        round(add_day_loss_amount, 1) as add_day_loss_balance,
        if(add_day_loss_cnt = 0, 0, round(add_day_loss_amount / add_day_loss_cnt, 1)) as add_day_loss_balance_avg,
        add_month_loss_cnt as add_mon_loss_cnt,
        round(add_month_loss_amount, 1) as add_mon_loss_balance,
        if(add_month_loss_cnt = 0, 0, round(add_month_loss_amount / add_month_loss_cnt, 1)) as add_mon_loss_balance_avg
    from sahm_ads.ads_sa_data_client_huoke_loss_di
    where init_date >= '{{start_date}}'
    and init_date <= '{{end_date}}'
"""

class DateType(enum.Enum):
    DAY = 'day'
    MONTH = 'month'
    LAST_MONTH = 'last_month'
    FULL = 'full'
    US_DAY = 'us_day'


def log_print(func):
    def wrapper(*args, **kwargs):
        logger.info(f"{func.__name__} is starting...")
        result = func(*args, **kwargs)
        logger.info(f"{func.__name__} is finished")
        return result

    return wrapper


@log_print
def parse_args():
    '''
    解析sh传入参数
    :return: 参数字典
    :rtype: dict
    '''
    global execution_date
    if sys.platform == 'win32':
        args_str = "execution_date=2024-03-22,sr_host=10.73.11.153,sr_port=9030,sr_user=starrocks,sr_password=starrocks,mysql_host=mysql-hk-platbss-uat.hszq8.com,mysql_port=3306,mysql_user=airflow_test,mysql_password=airflow_test,mysql_db=airflow_sahm_test"
    else:
        args_str = sys.argv[1]
    args = args_str.split(',')
    sh_args = {}
    for k in args:
        sh_args[k.split('=')[0]] = k.split('=')[1]
    print(sh_args)
    execution_date = sh_args['execution_date']
    return sh_args


@log_print
def get_feishu_group_conf():
    mysql_cursor.execute("SELECT group_name,access_token,secret FROM sys_alarm_group_config WHERE group_name='group_core_stat'")
    rs = mysql_cursor.fetchone()
    feishu_group_conf = {'secret': rs['secret'], 'access_token': rs['access_token']}
    logger.info(f'feishu_group_conf:{feishu_group_conf}')
    return feishu_group_conf


@log_print
def set_is_send_last_month_init():
    us_trade_date_max = get_last_month_us_trade_date_max()
    us_income_end_day = get_us_income(us_trade_date_max)
    logger.info(f'us_income_end_day:{us_income_end_day}')
    last_month = (datetime.strptime(execution_date, '%Y-%m-%d') - relativedelta(months=1)).strftime('%Y-%m')
    # 美股收入>0，数据库记录
    if us_income_end_day > 0:
        global send_last_month_bool
        # 无记录，插入
        mysql_cursor.execute(f"SELECT execution_date FROM sys_send_last_month_data_conf WHERE last_month='{last_month}'")
        rs = mysql_cursor.fetchone()
        logger.info(f'rs:{rs}')
        if rs is None:
            insert_sql = f'''INSERT INTO sys_send_last_month_data_conf(last_month, us_trade_date, execution_date)
    VALUES ('{last_month}', '{us_trade_date_max}', '{execution_date}')'''
            logger.info(f'insert_sql:{insert_sql}')
            mysql_cursor.execute(insert_sql)
            send_last_month_bool = True
        else:
            execution_date_record = rs['execution_date']
            # 有记录，判断是否发送
            if execution_date_record == execution_date:
                send_last_month_bool = True
    logger.info(f'send_last_month_bool:{send_last_month_bool}')


@log_print
def initialize():
    global mysql_conn, mysql_cursor, sr_conn, sr_cursor, execution_date, first_date
    sh_args = parse_args()
    spark = SparkSession.builder.appName(f"ads_sa_data_core_stat_feishu_di-{execution_date}").enableHiveSupport().getOrCreate()
    logger.info(f"sh_args:{sh_args}")
    mysql_conn_conf = {
        'host': sh_args['mysql_host']
        , 'port': sh_args['mysql_port']
        , 'user': sh_args['mysql_user']
        , 'password': sh_args['mysql_password']
        , 'database': sh_args['mysql_db']
    }

    mysql_conn = pymysql.connect(host=mysql_conn_conf['host'], port=int(mysql_conn_conf['port']),
                                 user=mysql_conn_conf['user'],
                                 password=mysql_conn_conf['password'], autocommit=True, charset='utf8',
                                 database=mysql_conn_conf['database'], cursorclass=pymysql.cursors.DictCursor)

    mysql_cursor = mysql_conn.cursor()
    sr_conn = pymysql.connect(host=sh_args['sr_host'], port=int(sh_args['sr_port']), user=sh_args['sr_user'],
                              password=sh_args['sr_password'], cursorclass=pymysql.cursors.DictCursor)
    sr_cursor = sr_conn.cursor()
    first_date = execution_date[0:8] + '01'
    logger.info('first_date:' + first_date)
    init_last_us_trade_date()
    # 判断周几
    global day_of_week
    day_of_week = datetime.strptime(execution_date, '%Y-%m-%d').weekday() + 1
    # 周几转成中文
    day_of_week_cns = ['一', '二', '三', '四', '五', '六', '日']
    global day_of_week_cn
    day_of_week_cn = day_of_week_cns[day_of_week - 1]
    logger.info(f'execution_date:{execution_date},day_of_week:{day_of_week},day_of_week_cn:{day_of_week_cn}')
    is_trade_date_init()
    set_is_send_last_month_init()


@log_print
def gen_sign(timestamp, secret):
    # 拼接timestamp和secret
    string_to_sign = '{}\n{}'.format(timestamp, secret)
    hmac_code = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()

    # 对结果进行base64处理
    sign = base64.b64encode(hmac_code).decode('utf-8')

    return sign


@log_print
def render_feishu_data(secret, elements_data):
    timestamp = str(round(time.time()))
    sign = gen_sign(timestamp, secret)
    data = {
        "timestamp": timestamp,
        "sign": sign,
        "msg_type": "interactive",
        "card": {
            "elements": elements_data,
        }
    }
    logger.info(f"feishu data {data}")
    return data


@log_print
def render_feishu_elements_data(feishu_content):
    elements = [
        {
            "tag": "column_set",
            "flex_mode": "none",
            "background_style": "grey",
            "columns": []
        },
        {
            "tag": "div",
            "fields": [
                {
                    "is_short": True,
                    "text": {
                        "tag": "lark_md",
                        "content": feishu_content
                    }
                }]
        }
    ]
    logger.debug(f'elements:{elements}')
    return elements


@log_print
def send_to_feishu(feishu_content):
    feishu_group_conf = get_feishu_group_conf()
    elements_data = render_feishu_elements_data(feishu_content)
    # title = '沙特核心指标'
    secret = feishu_group_conf['secret']
    access_token = feishu_group_conf['access_token']
    #secret = "qLcG90i3vmiD5Gm8qbkkVc"
    #access_token = "4847bc6d-27f3-4422-88ea-8ef654b2988f"
    feishu_data = render_feishu_data(secret, elements_data)
    #     飞书机器人文档
    # https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot
    # https://open.feishu.cn/open-apis/bot/v2/hook/d1ce98ae-ad6a-4f80-8124-ae08dc4b7b9e
    # https://open.feishu.cn/open-apis/bot/v2/hook/4847bc6d-27f3-4422-88ea-8ef654b2988f  qLcG90i3vmiD5Gm8qbkkVc
    url = f'https://open.feishu.cn/open-apis/bot/v2/hook/{access_token}'
    logger.info(url)
    headers = {'Content-Type': 'application/json'}
    r = requests.post(url, headers=headers, json=feishu_data).json()
    logger.info(f'发送飞书返回结果:{r}')
    # {'code': 19001, 'data': {}, 'msg': 'param invalid: incoming webhook access token invalid'}
    if r['StatusCode'] == 0:
        logger.info('飞书发送成功')
    else:
        logger.info(f"飞书发送失败{r['msg']}")


@log_print
def render_template(day_value_all_dict, value_dict):
    us_income_day = day_value_all_dict['us_income_day']
    us_penalty_day = day_value_all_dict['us_penalty_day']
    us_income_us_day = day_value_all_dict['us_income_us_day']
    us_penalty_us_day = day_value_all_dict['us_penalty_us_day']
    # 上个美股交易日，美股交易数据是否已产出
    if us_income_us_day > us_penalty_us_day:
        is_cleared_us_trade_data_us_day = True
        us_income_type_us_day = '美股收入'
    else:
        is_cleared_us_trade_data_us_day = False
        us_income_type_us_day = '美股融资利息收入'
    logger.info(f'is_cleared_us_trade_data_us_day:{is_cleared_us_trade_data_us_day}')
    # 美股交易日，美股交易数据是否已产出
    if us_income_day > us_penalty_day:
        is_cleared_us_trade_data = True
        us_income_type_yesterday = '美股收入'
    else:
        is_cleared_us_trade_data = False
        us_income_type_yesterday = '美股融资利息收入'
    logger.info(f'is_cleared_us_trade_data:{is_cleared_us_trade_data}')
#     full_acc_template = '''**【每日数据同步】**
# **日期：{{execution_date}}**
# **一、累计数据（开业至今）**
# **- 获客**
# 总注册人数 **{{reg_num_full}}**人，开户人数 **{{open_num_full}}**人，开户转化率 **{{open_convert_pct_full}}%**，
# 总入金人数 **{{assets_num_full}}**人，入金转化率 **{{assets_convert_pct_full}}%**，入金总额 **{{assets_balance_full}}**美元，人均入金金额 **{{assets_balance_avg_full}}**美元
# **- 交易**
# 交易人数 **{{trade_person_num_full}}**人，交易转化率 **{{trade_convert_pct_full}}%**，交易笔数 **{{trade_times_full}}**笔，人均交易笔数 **{{trade_times_avg_full}}**笔，交易金额 **{{trade_balance_full}}**美元，人均交易金额 **{{trade_balance_avg_full}}**美元
# **- 收入**
# 总收入 **{{total_income_full}}**美元，沙股收入 **{{sa_income_full}}**美元（占比 **{{sa_income_pct_full}}%**），美股收入 **{{us_income_full}}**美元（占比 **{{us_income_pct_full}}%**），入金用户贡献值 **{{user_contribution_avg_full}}**美元
# '''
    full_acc_template = '''**【每日数据同步】**
**日期：{{execution_date}}**
'''

    #####################昨日数据
    huoke_template_yesterday = '''
**二、昨日概览**
**1.获客**
注册人数 **{{reg_num_day}}**人，开户人数 **{{open_num_day}}**人，首开户人数 **{{first_open_num_day}}**人
入金人数 **{{assets_num_day}}**人，入金总额 **{{assets_balance_day}}**美元，人均入金金额 **{{assets_balance_avg_day}}**美元
首次入金人数 **{{first_assets_num_day}}**人，首次入金总额 **{{first_assets_balance_day}}**美元，人均首次入金金额 **{{first_assets_balance_avg_day}}**美元
流失人数 **{{day_loss_cnt_day}}**人，出资总额 **{{day_loss_balance_day}}**美元，人均出资金额 **{{day_loss_balance_avg_day}}**美元
新增流失人数 **{{add_day_loss_cnt_day}}**人，出资总额 **{{add_day_loss_balance_day}}**美元，人均出资金额 **{{add_day_loss_balance_avg_day}}**美元
'''

    huoke_template_first_day = '''
**一、当月数据**
**1.当月概览（当月行为数据）**
**-获客**
注册人数 **{{reg_num_day}}**人，开户人数 **{{open_num_day}}**人
入金人数 **{{assets_num_day}}**人，入金总额 **{{assets_balance_day}}**美元，人均入金金额 **{{assets_balance_avg_day}}**美元
首入金人数 **{{assets_num_day}}**人，首入金金额 **{{assets_balance_day}}**美元，人均首入金金额 **{{assets_balance_avg_day}}**美元
流失人数 **{{day_loss_cnt_day}}**人，出资总额 **{{day_loss_balance_day}}**美元，人均出资金额 **{{day_loss_balance_avg_day}}**美元
新增流失人数 **{{add_day_loss_cnt_day}}**人，出资总额 **{{add_day_loss_balance_day}}**美元，人均出资金额 **{{add_day_loss_balance_avg_day}}**美元
'''

    added_huoke_template_first_day = '''
**2.当月新增（新用户链路数据）**
**- 获客**
新增注册人数 **{{reg_num_day}}**人，开户人数 **{{added_open_num_day}}**人，开户转化率 **{{added_open_convert_pct_day}}%**， 
入金人数 **{{added_assets_num_day}}**人，入金转化率 **{{added_assets_convert_pct_day}}%**，入金总额 **{{added_assets_balance_total_day}}**美元，人均入金金额 **{{added_assets_balance_avg_day}}**美元
'''
    sa_close_explain = ''
    if is_sa_trade_date == 0:
        sa_close_explain = '说明：昨日沙股休市。'
        if is_us_trade_date == 0:
            sa_close_explain = '说明：昨日两市休市。'

    # 昨天沙股、美股数据--沙股开市
    sa_open_template_yesterday = '''
**2.昨日实际收入（不含代收）**
总收入 **{{total_income_day}}**美元，沙股收入 **{{sa_income_day}}**美元（占比 **{{sa_income_pct_day}}%**），''' + us_income_type_yesterday + ''' **{{us_income_day}}**美元（占比 **{{us_income_pct_day}}%**）；
沙股交易人数 **{{sa_trade_person_num_day}}**人，交易笔数 **{{sa_trade_times_day}}**笔，人均交易笔数 **{{sa_trade_times_avg_day}}**笔，交易金额 **{{sa_trade_balance_day}}**美元，人均交易金额 **{{sa_trade_balance_avg_day}}**美元
'''
    # 昨天沙股、美股数据--沙股休市
    # 沙股休市+(美股开市/美股休市)
    sa_close_template_yesterday = '''
**2.昨日实际收入（不含代收）**
总收入 **{{total_income_day}}**美元，''' + us_income_type_yesterday + ''' **{{us_income_day}}**美元（占比 **{{us_income_pct_day}}%**）

''' + sa_close_explain + '\n'
    #  本月第一天沙股、美股数据--沙股开市
    sa_open_template_first_day = '''**-交易**
交易人数 **{{sa_trade_person_num_day}}**人，交易笔数 **{{sa_trade_times_day}}**笔，人均交易笔数 **{{sa_trade_times_avg_day}}**笔，交易金额 **{{sa_trade_balance_day}}**美元，人均交易金额 **{{sa_trade_balance_avg_day}}**美元
**-实际收入（不含代收）**
总收入 **{{total_income_day}}**美元，沙股收入 **{{sa_income_day}}**美元（占比 **{{sa_income_pct_day}}%**），''' + us_income_type_yesterday + ''' **{{us_income_day}}**美元（占比 **{{us_income_pct_day}}%**）	
''' + added_huoke_template_first_day + '''**- 交易**
交易人数 **{{added_trade_person_num_day}}**人，交易转化率 **{{added_trade_convert_pct_day}}%**，交易笔数 **{{added_trade_times_day}}**笔，人均交易笔数 **{{added_trade_times_avg_day}}**笔，交易金额 **{{added_trade_balance_day}}**美元，人均交易金额 **{{added_trade_balance_avg_day}}**美元
**- 实际收入（不含代收）**
新增用户总收入 **{{added_total_income_day}}**美元，沙股收入 **{{added_sa_income_day}}**美元（占比 **{{added_sa_income_pct_day}}%**），''' + us_income_type_yesterday + ''' **{{added_us_income_day}}**美元（占比 **{{added_us_income_pct_day}}%**），入金用户贡献值 **{{added_user_contribution_avg_day}}**美元
'''

    # 本月第一天沙股、美股数据--沙股休市
    sa_close_template_first_day = '''**-交易**
''' + sa_close_explain + '''
**-实际收入（不含代收）**
总收入 **{{total_income_day}}**美元，''' + us_income_type_yesterday + ''' **{{us_income_day}}**美元（占比 **{{us_income_pct_day}}%**）
''' + added_huoke_template_first_day + '''**- 交易**
''' + sa_close_explain + '''
**- 实际收入（不含代收）**
新增用户总收入 **{{added_total_income_day}}**美元，''' + us_income_type_yesterday + ''' **{{added_us_income_day}}**美元（占比 **{{added_us_income_pct_day}}%**），入金用户贡献值 **{{added_user_contribution_avg_day}}**美元
'''
    if is_sa_trade_date:
        sa_us_template_yesterday = sa_open_template_yesterday
        sa_month_template_first_day = sa_open_template_first_day
    else:
        sa_us_template_yesterday = sa_close_template_yesterday
        sa_month_template_first_day = sa_close_template_first_day

    # 上个美股交易日是沙股交易日
    if is_sa_trade_date_last_us:
        template_last_us_date = '''
**3.{{last_us_trade_date_month}}月{{last_us_trade_date_day}}日双市场实际收入（不含代收）**
总收入 **{{total_income_us_day}}**美元，沙股收入 **{{sa_income_us_day}}**美元（占比 **{{sa_income_pct_us_day}}%**），''' + us_income_type_us_day + ''' **{{us_income_us_day}}**美元（占比 **{{us_income_pct_us_day}}%**）；
交易人数 **{{trade_person_num_us_day}}**人，交易笔数 **{{trade_times_us_day}}**笔，人均交易笔数 **{{trade_times_avg_us_day}}**笔，交易金额 **{{trade_balance_us_day}}**美元，人均交易金额 **{{trade_balance_avg_us_day}}**美元
'''
    else:  # 上个美股交易日不是沙股交易日
        template_last_us_date = '''
**3.{{last_us_trade_date_month}}月{{last_us_trade_date_day}}日美股实际收入（不含代收）**
总收入 **{{total_income_us_day}}**美元，''' + us_income_type_us_day + '''  **{{us_income_us_day}}**美元（占比 **{{us_income_pct_us_day}}%**）；
''' + (
            "交易人数 **{{trade_person_num_us_day}}**人，交易笔数 **{{trade_times_us_day}}**笔，人均交易笔数 **{{trade_times_avg_us_day}}**笔，交易金额 **{{trade_balance_us_day}}**美元，人均交易金额 **{{trade_balance_avg_us_day}}**美元\n" if is_cleared_us_trade_data_us_day else '')

    day_template = huoke_template_yesterday + sa_us_template_yesterday + template_last_us_date
    day_render = Template(day_template).render(value_dict)
    print(f'day_render:{day_render}')
    month_template_title_not_first_day = '\n**一、当月数据**'
    month_template_content_not_first_day = '''
**1.当月概览（当月行为数据）**
**- 获客**
注册人数 **{{reg_num_month}}**人，开户人数 **{{open_num_month}}**人，
入金人数 **{{assets_num_month}}**人，入金总额 **{{assets_balance_month}}**美元，人均入金金额 **{{assets_balance_avg_month}}**美元
首入金人数 **{{first_assets_num_month}}**人，首入金金额 **{{first_assets_balance_month}}**美元，人均首入金金额 **{{first_assets_balance_avg_month}}**美元
流失人数 **{{mon_loss_cnt_month}}**人，出资总额 **{{mon_loss_balance_month}}**美元，人均出资金额 **{{mon_loss_balance_avg_month}}**美元
新增流失人数 **{{add_mon_loss_cnt_month}}**人，出资总额 **{{add_mon_loss_balance_month}}**美元，人均出资金额 **{{add_mon_loss_balance_avg_month}}**美元
**- 交易**
交易人数 **{{trade_person_num_month}}**人，交易笔数 **{{trade_times_month}}**笔，人均交易笔数 **{{trade_times_avg_month}}**笔，交易金额 **{{trade_balance_month}}**美元，人均交易金额 **{{trade_balance_avg_month}}**美元
**- 实际收入（不含代收）**
总收入 **{{total_income_month}}**美元，沙股收入 **{{sa_income_month}}**美元（占比 **{{sa_income_pct_month}}%**），美股收入 **{{us_income_month}}**美元（占比 **{{us_income_pct_month}}%**）				

**2.当月新增（新用户链路数据）**
**- 获客**
新增注册人数 **{{reg_num_month}}**人，开户人数 **{{added_open_num_month}}**人，开户转化率 **{{added_open_convert_pct_month}}%**， 
入金人数 **{{added_assets_num_month}}**人，入金转化率 **{{added_assets_convert_pct_month}}%**，入金总额 **{{added_assets_balance_total_month}}**美元，人均入金金额 **{{added_assets_balance_avg_month}}**美元
**- 交易**
交易人数 **{{added_trade_person_num_month}}**人，交易转化率 **{{added_trade_convert_pct_month}}%**，交易笔数 **{{added_trade_times_month}}**笔，人均交易笔数 **{{added_trade_times_avg_month}}**笔，交易金额 **{{added_trade_balance_month}}**美元，人均交易金额 **{{added_trade_balance_avg_month}}**美元
**- 实际收入（不含代收）**
新增用户总收入 **{{added_total_income_month}}**美元，沙股收入 **{{added_sa_income_month}}**美元（占比 **{{added_sa_income_pct_month}}%**），美股收入 **{{added_us_income_month}}**美元（占比 **{{added_us_income_pct_month}}%**），入金用户贡献值 **{{added_user_contribution_avg_month}}**美元
'''
    month_template_not_first_day = month_template_title_not_first_day + month_template_content_not_first_day
    month_template = month_template_not_first_day if first_date != execution_date else (huoke_template_first_day + sa_month_template_first_day)
    month_render = Template(month_template).render(value_dict)

    full_acc_render = Template(full_acc_template).render(value_dict)
    print(f'full_acc_render:{full_acc_render}')
    print(f'month_render:{month_render}')
    # 月初首日累计模板 统计上个月累计数据
    acc_month_template_last_month = month_template_content_not_first_day.replace('_month', '_last_month')
    acc_month_template_last_month = '**\n三、{{last_month_th}}月累计**' + acc_month_template_last_month
    last_month_render = Template(acc_month_template_last_month).render(value_dict)
    print(f'last_month_render:{last_month_render}')

#     indicator_measure = '''
# *口径说明：
# 1.开业数据日期： 2023-10-25至昨日
# 2.当月累计：当月 新注册用户和老用户在当月发生的行为数据
# 3.昨日概览：新注册用户和老用户在当天发生的行为数据
# 4.开户转化率 = 开户人数/注册人数
# 5.入金转化率 = 入金人数/开户人数
# 6.交易转化率 = 交易人数/入金人数
# 7.入金用户贡献值 = 总收入/入金人数
# 8.美股交易和交易收入数据 T+2产出（逢周末和节假日顺延）
# 9.收入含代收代缴费用*
#     '''

    indicator_measure = '''
*口径说明：
1.当月累计：当月新注册用户和老用户在当月发生的行为数据
2.昨日概览：新注册用户和老用户在当天发生的行为数据
3.开户转化率 = 开户人数/注册人数
4.入金转化率 = 入金人数/开户人数
5.交易转化率 = 交易人数/入金人数
6.入金用户贡献值 = 总收入/入金人数
7.美股交易和交易收入数据 T+2产出（逢周末和节假日顺延）
8.流失人数、出资金额定义：当月/当日有出资且当月月末/当日期末资产<10SAR（如果当月还未结束则获取到最新日）的人数及其对应在当月/当日的出资金额。
9.新增流失人数、出资金额定义：当月/当日首入资的用户在当月/当日有出资且当月月未/当日资产<10SAR（如果当月还未结束则获取到最新日）的人数及其对应在当月/当日的出资金额
10.实际收入：交易佣金收入 + 融资融券收入*
    '''
    feishu_content = full_acc_render + '\n' + month_render + '\n' + day_render + (
        ('\n' + last_month_render) if send_last_month_bool else '') + '\n' + indicator_measure

    # feishu_content = month_render + '\n' + day_render + (('\n' + last_month_render) if send_last_month_bool else '') + '\n' + indicator_measure
    return feishu_content


@log_print
def init_last_us_trade_date() -> datetime.date:
    '''
    上一个美股交易日
    '''
    global last_us_trade_date
    sql = f'''
            SELECT trade_date
        FROM sahm_dim.dim_sa_pub_trade_date_df
        WHERE us_trade_status = 1
          AND trade_date < '{execution_date}'
        ORDER BY trade_date DESC
        LIMIT 1;
            '''
    sr_cursor.execute(sql)
    rs = sr_cursor.fetchone()
    last_us_trade_date = str(rs['trade_date'])
    return last_us_trade_date


@log_print
def get_stat_value(sql: str, start_date: str, end_date: str):
    '''
    执行sql并获取统计值
    :param sql:
    :type sql:
    :param start_date:
    :type start_date:
    :param end_date:
    :type end_date:
    :return:
    :rtype:
    '''
    sql_render = Template(sql).render({'start_date': f'{start_date}', 'end_date': f'{end_date}'})
    print('sql_render:', sql_render)
    sr_cursor.execute(sql_render)
    rs = sr_cursor.fetchone()
    return rs


@log_print
def unit_transfer(value_dict: dict):
    '''
    金额单位转换，小于1亿，使用万为单位，大于1亿，使用亿为单位
    :param value_dict:
    :type value_dict:
    :return:
    :rtype:
    '''
    for k, v in value_dict.items():
        if k.__contains__('balance') or k.__contains__('income') or k.__contains__('times'):
            if v >= 100000000:
                value_dict[k] = f'{round(v / 100000000, 1):,}' + '亿'
            elif v >= 10000:
                value_dict[k] = f'{round(v / 10000, 1):,}' + '万'
            elif v >= 1000:
                value_dict[k] = f'{v:,}'
        elif v >= 1000:
            # 增加千分号
            value_dict[k] = f'{v:,}'


@log_print
def key_transfer(value_dic: dict, date_type: enum.Enum):
    new_value_dict = {}
    for k, v in value_dic.items():
        new_key = k + '_' + date_type.value
        new_value_dict[new_key] = v
    value_dic.clear()
    value_dic.update(new_value_dict)


@log_print
def is_trade_date_init():
    is_us_trade_date()
    is_sa_trade_date()
    is_sa_trade_date_last_us()


@log_print
def get_us_income(last_month_us_trade_date_max: str):
    '''
    上个月最后一个美股交易日收入
    :return:
    :rtype:
    '''
    sql = f'''
          SELECT  coalesce(SUM(trade_fare0_stock + trade_farex_stock + trade_fare0_der + trade_farex_der +
        trade_fare0_other + trade_farex_other),0) AS last_month_end_day_us_income
FROM sahm_ads.ads_sa_data_client_income_data_member_di
WHERE trade_date = '{last_month_us_trade_date_max}'
  AND exchange_type = 'P' 
            '''
    logger.info(f'上个月最后一个美股交易日{last_month_us_trade_date_max}收入SQL:{sql}')
    sr_cursor.execute(sql)
    rs = sr_cursor.fetchone()
    last_month_end_day_us_income = rs['last_month_end_day_us_income']
    logger.info(f'上个月最后一个美股交易日{last_month_us_trade_date_max}收入:{last_month_end_day_us_income}')
    return last_month_end_day_us_income


@log_print
def get_last_month_us_trade_date_max():
    '''
    获取上个月最后一个美股交易日
    :return:
    :rtype:
    '''
    last_month_us_trade_sql = f'''
            SELECT trade_date
        FROM sahm_dim.dim_sa_pub_trade_date_df
        WHERE us_trade_status = 1
          AND trade_date < concat(substr('{execution_date}',1,8),'01')
        ORDER BY trade_date DESC
        LIMIT 1;
            '''
    logger.info(f'last_month_us_trade_sql:{last_month_us_trade_sql}')
    sr_cursor.execute(last_month_us_trade_sql)
    rs = sr_cursor.fetchone()
    last_month_us_trade_date_max = str(rs['trade_date'])
    logger.info(f'last_month_us_trade_date_max:{last_month_us_trade_date_max}')
    return last_month_us_trade_date_max


@log_print
def is_us_trade_date():
    global is_us_trade_date
    sql = f"select trade_date from  sahm_dim.dim_sa_pub_trade_date_df where trade_date='{execution_date}' and us_trade_status=1 limit 1"
    sr_cursor.execute(sql)
    rs = sr_cursor.fetchone()
    if rs:
        is_us_trade_date = True
    else:
        is_us_trade_date = False


@log_print
def is_sa_trade_date():
    global is_sa_trade_date
    sql = f"select trade_date from  sahm_dim.dim_sa_pub_trade_date_df where trade_date='{execution_date}' and sa_trade_status=1 limit 1"
    sr_cursor.execute(sql)
    rs = sr_cursor.fetchone()
    if rs:
        is_sa_trade_date = True
    else:
        is_sa_trade_date = False


@log_print
def is_sa_trade_date_last_us():
    global is_sa_trade_date_last_us
    sql = f"select trade_date from  sahm_dim.dim_sa_pub_trade_date_df where trade_date='{last_us_trade_date}' and sa_trade_status=1 limit 1"
    sr_cursor.execute(sql)
    rs = sr_cursor.fetchone()
    if rs:
        is_sa_trade_date_last_us = True
    else:
        is_sa_trade_date_last_us = False


@log_print
def close_conn():
    mysql_cursor.close()
    mysql_conn.close()
    sr_cursor.close()
    sr_conn.close()


@log_print
def main():
    # 初始化spark
    initialize()
    # send_to_feishu()
    last_us_trade_date_month = int(last_us_trade_date[5:7])
    last_us_trade_date_day = int(last_us_trade_date[8:10])
    print(last_us_trade_date)

    # huoke_full_value = get_stat_value(huoke_sql, '2023-10-25', execution_date)
    # income_full_value = get_stat_value(income_sql, '2023-10-25', execution_date)
    # trade_full_value = get_stat_value(trade_sql, '2023-10-25', execution_date)
    # full_value_dict = {**huoke_full_value, **income_full_value, **trade_full_value}
    # key_transfer(full_value_dict, DateType.FULL)

    huoke_month_value = get_stat_value(huoke_sql, first_date, execution_date)
    income_month_value = get_stat_value(income_sql, first_date, execution_date)
    trade_month_value = get_stat_value(trade_sql, first_date, execution_date)
    loss_month_value = get_stat_value(loss_sql, execution_date, execution_date) # 当月取执行日期
    print(f"loss_month_value:{loss_month_value}")
    month_value_dict = {**huoke_month_value, **income_month_value, **trade_month_value, **loss_month_value}
    key_transfer(month_value_dict, DateType.MONTH)

    # 上个月累计数据
    if send_last_month_bool:
        start_date_last_month = (datetime.strptime(f"{execution_date[:7]}-01", '%Y-%m-%d') - relativedelta(months=1)).strftime('%Y-%m-%d')
        end_date_last_month = (datetime.strptime(first_date, '%Y-%m-%d') - relativedelta(days=1)).strftime('%Y-%m-%d')
        huoke_month_value_last_month = get_stat_value(huoke_sql, start_date_last_month, end_date_last_month)
        income_month_value_last_month = get_stat_value(income_sql, start_date_last_month, end_date_last_month)
        trade_month_value_last_month = get_stat_value(trade_sql, start_date_last_month, end_date_last_month)
        loss_month_value_last_month = get_stat_value(loss_sql, end_date_last_month, end_date_last_month) # 上月取上月最后一天
        month_value_dict_last_month = {**huoke_month_value_last_month, **income_month_value_last_month, **trade_month_value_last_month, **loss_month_value_last_month}
        key_transfer(month_value_dict_last_month, DateType.LAST_MONTH)
        month_value_dict.update(month_value_dict_last_month)

    huoke_day_value = get_stat_value(huoke_sql, execution_date, execution_date)
    income_day_value = get_stat_value(income_sql, execution_date, execution_date)
    trade_day_value = get_stat_value(trade_sql, execution_date, execution_date)
    loss_day_value = get_stat_value(loss_sql, execution_date, execution_date) # 当天取执行日期
    day_value_dict = {**huoke_day_value, **income_day_value, **trade_day_value, **loss_day_value}
    key_transfer(day_value_dict, DateType.DAY)

    huoke_us_day_value = get_stat_value(huoke_sql, last_us_trade_date, last_us_trade_date)
    income_us_day_value = get_stat_value(income_sql, last_us_trade_date, last_us_trade_date)
    trade_us_day_value = get_stat_value(trade_sql, last_us_trade_date, last_us_trade_date)
    loss_us_day_value = get_stat_value(loss_sql, last_us_trade_date, last_us_trade_date) # 上个美股交易日取上个美股交易日
    us_day_value_dict = {**huoke_us_day_value, **income_us_day_value, **trade_us_day_value, **loss_us_day_value}
    key_transfer(us_day_value_dict, DateType.US_DAY)
    print(us_day_value_dict)
    # print(full_value_dict)
    print(month_value_dict)
    print(day_value_dict)
    # 在单位换之前,获取美股融资利息和美股收入（上一个美股交易日）
    day_value_all_dict = {**day_value_dict, **us_day_value_dict}
    # for v in [full_value_dict, month_value_dict, day_value_dict, us_day_value_dict]:
    #     unit_transfer(v)
    for v in [month_value_dict, day_value_dict, us_day_value_dict]:
        unit_transfer(v)
    last_month_th = int((datetime.strptime(execution_date, '%Y-%m-%d') - relativedelta(months=1)).strftime('%m'))
    print('last_month_th:', last_month_th)
    # value_dict = {**full_value_dict, **month_value_dict, **day_value_dict, **us_day_value_dict,
    #               'last_us_trade_date_month': last_us_trade_date_month,
    #               'last_us_trade_date_day': last_us_trade_date_day, 'execution_date': execution_date,
    #               'day_of_week_cn': day_of_week_cn,
    #               'last_month_th': last_month_th}

    value_dict = {**month_value_dict, **day_value_dict, **us_day_value_dict,
                  'last_us_trade_date_month': last_us_trade_date_month,
                  'last_us_trade_date_day': last_us_trade_date_day, 'execution_date': execution_date,
                  'day_of_week_cn': day_of_week_cn,
                  'last_month_th': last_month_th}

    feishu_content = render_template(day_value_all_dict, value_dict)
    print(feishu_content)
    send_to_feishu(feishu_content)
    close_conn()


if __name__ == '__main__':
    main()

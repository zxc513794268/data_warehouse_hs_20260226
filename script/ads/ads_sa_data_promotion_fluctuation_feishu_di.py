from typing import List

from jinja2 import FileSystemLoader, Template
import copy
import json
import datetime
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
group_names: List[str]

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("root")

metric_list = ['reg', 'open', 'assets', 'first_assets']
minus_days_dict = {'day': 1, 'week': 7}
metric_cn_dict = {
    'reg': '注册人数',
    'open': '开户人数',
    'assets': '入资人数',
    'first_assets': '首入资人数'
}
t_detail_line_sql = '''
WITH huoke_data_deposit AS (SELECT init_date
                                 , deposit_attribution_channel AS deposit_channel
                                 , SUM(is_assets)              AS is_assets
                                 , SUM(is_first_assets)        AS is_first_assets
                            FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                            WHERE init_date >= '{{start_date}}'
                              AND init_date <= '{{execution_date}}'
                            GROUP BY init_date, deposit_attribution_channel)
   , qudao_data AS (SELECT sell_channel
                         , department
                         , channel_name
                         , parent_id1_name -- 一级渠道结构名
                         , parent_id2_name -- 二级渠道结构名
                    FROM sahm_dim.view_dim_sa_pub_market_channel_rt)
   , t_detail AS (SELECT tc.init_date
                       , tn.department
                       , tn.parent_id1_name
                       , tn.parent_id2_name
                       , IFNULL(tc.is_first_assets, 0) AS is_first_assets
                  FROM huoke_data_deposit tc
                           LEFT JOIN qudao_data tn
                                     ON tc.deposit_channel = tn.sell_channel)
'''
line_first_level_sql_template = t_detail_line_sql + '''
SELECT CAST(init_date AS VARCHAR)                                        AS init_date
     , 1                                                                 AS parent_level
     , SUM(IF(parent_id1_name = 'Ad-Network', is_first_assets, 0))       AS ad_network_first_asset_cnt
     , SUM(IF(parent_id1_name = 'App & Site', is_first_assets, 0))       AS app_site_first_asset_cnt
     , SUM(IF(parent_id1_name = 'Internal Usage', is_first_assets, 0))   AS internal_usage_first_asset_cnt
     , SUM(IF(parent_id1_name = 'KOL', is_first_assets, 0))              AS kol_first_asset_cnt
     , SUM(IF(parent_id1_name = 'Media Buying', is_first_assets, 0))     AS media_buying_first_asset_cnt
     , SUM(IF(parent_id1_name = 'Social Media Ads', is_first_assets, 0)) AS social_media_ads_first_asset_cnt
FROM t_detail
WHERE department = 'Promotion Dept'
GROUP BY init_date
ORDER BY init_date;
'''

line_second_level_sql_template = t_detail_line_sql + '''
SELECT CAST(init_date AS VARCHAR)                                        AS init_date
     , 2                                                                 AS parent_level
     , SUM(IF(parent_id2_name = 'Google SEM Ads', is_first_assets, 0))   AS google_sem_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Facebook Ads', is_first_assets, 0))     AS facebook_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Twitter Ads', is_first_assets, 0))      AS twitter_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Snapchat Ads', is_first_assets, 0))     AS snapchat_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Apple Search Ads', is_first_assets, 0)) AS apple_search_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Bing Ads', is_first_assets, 0))         AS bing_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Yahoo Ads', is_first_assets, 0))        AS yahoo_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Bigo Ads', is_first_assets, 0))         AS bigo_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Petal Ads', is_first_assets, 0))        AS petal_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'TikTok Ads', is_first_assets, 0))       AS tiktok_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Linkedin Ads', is_first_assets, 0))     AS linkedin_ads_first_asset_cnt
     , SUM(IF(parent_id2_name = 'Google UAC Ads', is_first_assets, 0))   AS google_uac_ads_first_asset_cnt
FROM t_detail
WHERE department = 'Promotion Dept'
   AND parent_id1_name = 'Media Buying'
GROUP BY init_date
ORDER BY init_date;
'''
day_sql_template = '''
WITH huoke_data_reg AS (SELECT init_date
                             , reg_attribution_channel AS reg_channel
                             , SUM(is_first_reg)       AS is_reg
                        FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                        WHERE init_date >= '{{start_date}}'
                          AND init_date <= '{{execution_date}}'
                        GROUP BY init_date, reg_attribution_channel)
   , huoke_data_open AS (SELECT init_date
                              , open_attribution_channel                                          AS open_channel
                              , SUM(IF(is_sa_first_open = 1, is_sa_first_open, is_us_first_open)) AS is_open
                         FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                         WHERE init_date >= '{{start_date}}'
                           AND init_date <= '{{execution_date}}'
                         GROUP BY init_date, open_attribution_channel)
   , huoke_data_deposit AS (SELECT init_date
                                 , deposit_attribution_channel AS deposit_channel
                                 , SUM(is_assets)              AS is_assets
                                 , SUM(is_first_assets)        AS is_first_assets
                            FROM sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
                            WHERE init_date >= '{{start_date}}'
                              AND init_date <= '{{execution_date}}'
                            GROUP BY init_date, deposit_attribution_channel)
   , qudao_data AS (SELECT sell_channel
                         , department
                         , channel_name
                         , parent_id1_name -- 一级渠道结构名
                         , parent_id2_name -- 二级渠道结构名
                    FROM sahm_dim.view_dim_sa_pub_market_channel_rt)
   , t_detail AS (SELECT tm.channel         AS sell_channel
                       , tn.department      AS department
                       , tn.channel_name    AS channel_name
                       , tn.parent_id1_name
                       , tn.parent_id2_name
                       , tm.is_reg          AS is_reg
                       , tm.init_date       AS init_date
                       , tm.is_open         AS is_open
                       , tm.is_assets       AS is_assets
                       , tm.is_first_assets AS is_first_assets
                  FROM (SELECT COALESCE(Ta.init_date, Tb.init_date, Tc.init_date)            AS init_date
                             , COALESCE(Ta.reg_channel, Tb.open_channel, Tc.deposit_channel) AS channel
                             , IFNULL(Ta.is_reg, 0)                                          AS is_reg
                             , IFNULL(Tb.is_open, 0)                                         AS is_open
                             , IFNULL(Tc.is_assets, 0)                                       AS is_assets
                             , IFNULL(Tc.is_first_assets, 0)                                 AS is_first_assets
                        FROM huoke_data_reg Ta FULL OUTER JOIN huoke_data_open Tb
                        ON Ta.init_date = Tb.init_date AND Ta.reg_channel = Tb.open_channel
                            FULL OUTER JOIN huoke_data_deposit Tc
                            ON (Ta.init_date = Tc.init_date AND Ta.reg_channel = Tc.deposit_channel) OR
                            (Tb.init_date = Tc.init_date AND Tb.open_channel = Tc.deposit_channel)) tm
                           LEFT JOIN qudao_data tn
                                     ON tm.channel = tn.sell_channel)
   , t_summary AS (SELECT init_date
                        , 1                    AS parent_level
                        , parent_id1_name      AS parent_id_name
                        , SUM(is_reg)          AS reg_num
                        , SUM(is_open)         AS open_num
                        , SUM(is_assets)       AS assets_num
                        , SUM(is_first_assets) AS first_assets_num
                   FROM t_detail
                   WHERE department = 'Promotion Dept'
                   GROUP BY init_date, parent_id1_name
                   UNION ALL
                   SELECT init_date
                        , 2                    AS parent_level
                        , parent_id2_name      AS parent_id_name
                        , SUM(is_reg)          AS reg_num
                        , SUM(is_open)         AS open_num
                        , SUM(is_assets)       AS assets_num
                        , SUM(is_first_assets) AS first_assets_num
                   FROM t_detail
                   WHERE department = 'Promotion Dept'
                     AND parent_id1_name = 'Media Buying'
                   GROUP BY init_date, parent_id2_name)
   , t_curr AS (SELECT '{{execution_date}}'          AS init_date
                     , parent_level
                     , parent_id_name
                     , COALESCE(reg_num, 0)          AS curr_reg_num
                     , COALESCE(open_num, 0)         AS curr_open_num
                     , COALESCE(assets_num, 0)       AS curr_assets_num
                     , COALESCE(first_assets_num, 0) AS curr_first_assets_num
                FROM t_summary
                WHERE init_date = '{{execution_date}}')
   , t_prev AS (SELECT '{{start_date}}'              AS init_date
                     , parent_level
                     , parent_id_name
                     , COALESCE(reg_num, 0)          AS prev_reg_num
                     , COALESCE(open_num, 0)         AS prev_open_num
                     , COALESCE(assets_num, 0)       AS prev_assets_num
                     , COALESCE(first_assets_num, 0) AS prev_first_assets_num
                FROM t_summary
                WHERE init_date = '{{start_date}}')
   , t_curr_prev AS (SELECT t1.parent_level
                          , t1.parent_id_name
                          , t1.curr_reg_num
                          , t1.curr_open_num
                          , t1.curr_assets_num
                          , t1.curr_first_assets_num
                          , t1.prev_reg_num
                          , t1.prev_open_num
                          , t1.prev_assets_num
                          , t1.prev_first_assets_num
                          , t1.curr_reg_num - t1.prev_reg_num                   AS reg_num_diff
                          , t1.curr_open_num - t1.prev_open_num                 AS open_num_diff
                          , t1.curr_assets_num - t1.prev_assets_num             AS assets_num_diff
                          , t1.curr_first_assets_num - t1.prev_first_assets_num AS first_assets_num_diff
                     FROM (SELECT COALESCE(curr.parent_level, prv.parent_level)     AS parent_level
                                , COALESCE(curr.parent_id_name, prv.parent_id_name) AS parent_id_name
                                , COALESCE(curr.curr_reg_num, 0)                    AS curr_reg_num
                                , COALESCE(curr.curr_open_num, 0)                   AS curr_open_num
                                , COALESCE(curr.curr_assets_num, 0)                 AS curr_assets_num
                                , COALESCE(curr.curr_first_assets_num, 0)           AS curr_first_assets_num
                                , COALESCE(prv.prev_reg_num, 0)                     AS prev_reg_num
                                , COALESCE(prv.prev_open_num, 0)                    AS prev_open_num
                                , COALESCE(prv.prev_assets_num, 0)                  AS prev_assets_num
                                , COALESCE(prv.prev_first_assets_num, 0)            AS prev_first_assets_num
                           FROM t_curr curr FULL JOIN t_prev prv
                           ON curr.parent_level= prv.parent_level
                               AND curr.parent_id_name = prv.parent_id_name) t1
                     WHERE t1.curr_reg_num
                               + t1.curr_open_num
                               + t1.curr_assets_num
                               + t1.curr_first_assets_num
                               + t1.prev_reg_num
                               + t1.prev_open_num
                               + t1.prev_assets_num
                               + t1.prev_first_assets_num > 0)
   , t_total AS (SELECT parent_id_name
                      , parent_level
                      , total_curr_reg_num
                      , total_curr_open_num
                      , total_curr_assets_num
                      , total_curr_first_assets_num
                      , total_prev_reg_num
                      , total_prev_open_num
                      , total_prev_assets_num
                      , total_prev_first_assets_num
                      , total_reg_num_diff
                      , total_open_num_diff
                      , total_assets_num_diff
                      , total_first_assets_num_diff
                      , IF(total_prev_reg_num = 0, '-', ROUND(total_reg_num_diff / total_prev_reg_num * 100, 1)) AS reg_num_dod -- 总计的环比保留一位小数
                      , IF(total_prev_open_num = 0, '-',
                           ROUND(total_open_num_diff / total_prev_open_num * 100, 1))                            AS open_num_dod
                      , IF(total_prev_assets_num = 0, '-',
                           ROUND(total_assets_num_diff / total_prev_assets_num * 100, 1))                        AS assets_num_dod
                      , IF(total_prev_first_assets_num = 0, '-',
                           ROUND(total_first_assets_num_diff / total_prev_first_assets_num * 100, 1))            AS first_assets_num_dod
                      , IF(total_reg_num_diff = 0, '-', ROUND(total_reg_num_diff / total_reg_num_diff * 100, 0)) AS diff_reg_num_pct
                      , IF(total_open_num_diff = 0, '-',
                           ROUND(total_open_num_diff / total_open_num_diff * 100, 0))                            AS diff_open_num_pct
                      , IF(total_assets_num_diff = 0, '-',
                           ROUND(total_assets_num_diff / total_assets_num_diff * 100, 0))                        AS diff_assets_num_pct
                      , IF(total_first_assets_num_diff = 0, '-',
                           ROUND(total_first_assets_num_diff / total_first_assets_num_diff * 100, 0))            AS diff_first_assets_num_pct
                      , -1                                                                                       AS order_flag
                 FROM (SELECT '总计'                     AS parent_id_name
                            , parent_level
                            , SUM(curr_reg_num)          AS total_curr_reg_num
                            , SUM(curr_open_num)         AS total_curr_open_num
                            , SUM(curr_assets_num)       AS total_curr_assets_num
                            , SUM(curr_first_assets_num) AS total_curr_first_assets_num
                            , SUM(prev_reg_num)          AS total_prev_reg_num
                            , SUM(prev_open_num)         AS total_prev_open_num
                            , SUM(prev_assets_num)       AS total_prev_assets_num
                            , SUM(prev_first_assets_num) AS total_prev_first_assets_num
                            , SUM(reg_num_diff)          AS total_reg_num_diff
                            , SUM(open_num_diff)         AS total_open_num_diff
                            , SUM(assets_num_diff)       AS total_assets_num_diff
                            , SUM(first_assets_num_diff) AS total_first_assets_num_diff
                       FROM t_curr_prev
                       GROUP BY parent_level) t1)
   , t_day AS ((SELECT COALESCE(t1.parent_id_name, '-')                                                                     AS parent_id_name
                     , t1.parent_level
                     , t1.curr_reg_num
                     , t1.curr_open_num
                     , t1.curr_assets_num
                     , t1.curr_first_assets_num
                     , t1.prev_reg_num
                     , t1.prev_open_num
                     , t1.prev_assets_num
                     , t1.prev_first_assets_num
                     , t1.reg_num_diff
                     , t1.open_num_diff
                     , t1.assets_num_diff
                     , t1.first_assets_num_diff
                     , IF(prev_reg_num = 0, '-', ROUND(t1.reg_num_diff / t1.prev_reg_num * 100, 0))                         AS reg_num_dod
                     , IF(prev_open_num = 0, '-', ROUND(t1.open_num_diff / t1.prev_open_num * 100, 0))                      AS open_num_dod
                     , IF(prev_assets_num = 0, '-', ROUND(t1.assets_num_diff / t1.prev_assets_num * 100, 0))                AS assets_num_dod
                     , IF(prev_first_assets_num = 0, '-',
                          ROUND(t1.first_assets_num_diff / t1.prev_first_assets_num * 100, 0))                              AS first_assets_num_dod
                     , IF(t3.total_reg_num_diff = 0, '-', ROUND(t1.reg_num_diff / t3.total_reg_num_diff * 100, 0))          AS diff_reg_num_pct
                     , IF(t3.total_open_num_diff = 0, '-', ROUND(t1.open_num_diff / t3.total_open_num_diff * 100, 0))       AS diff_open_num_pct
                     , IF(t3.total_assets_num_diff = 0, '-', ROUND(t1.assets_num_diff / t3.total_assets_num_diff * 100, 0)) AS diff_assets_num_pct
                     , IF(t3.total_first_assets_num_diff = 0, '-',
                          ROUND(t1.first_assets_num_diff / t3.total_first_assets_num_diff * 100, 0))                        AS diff_first_assets_num_pct
                     , t1.curr_reg_num                                                                                      AS order_flag
                FROM t_curr_prev t1
                         CROSS JOIN t_total t3
                                    ON t1.parent_level = t3.parent_level))
SELECT parent_level
     , parent_id_name AS curr_channel_parent
     , curr_reg_num
     , curr_open_num
     , curr_assets_num
     , curr_first_assets_num
     , parent_id_name AS prev_channel_parent
     , prev_reg_num
     , prev_open_num
     , prev_assets_num
     , prev_first_assets_num
     , parent_id_name AS channel_parent_dod
     , reg_num_dod
     , open_num_dod
     , assets_num_dod
     , first_assets_num_dod
     , parent_id_name AS channel_parent_diff
     , reg_num_diff
     , open_num_diff
     , assets_num_diff
     , first_assets_num_diff
     , parent_id_name AS channel_parent_pct
     , diff_reg_num_pct
     , diff_open_num_pct
     , diff_assets_num_pct
     , diff_first_assets_num_pct
     , order_flag
FROM t_day
UNION ALL
SELECT parent_level
     , parent_id_name AS curr_channel_parent
     , total_curr_reg_num
     , total_curr_open_num
     , total_curr_assets_num
     , total_curr_first_assets_num
     , parent_id_name AS prev_channel_parent
     , total_prev_reg_num
     , total_prev_open_num
     , total_prev_assets_num
     , total_prev_first_assets_num
     , parent_id_name AS channel_parent_dod
     , reg_num_dod
     , open_num_dod
     , assets_num_dod
     , first_assets_num_dod
     , parent_id_name AS channel_parent_diff
     , total_reg_num_diff
     , total_open_num_diff
     , total_assets_num_diff
     , total_first_assets_num_diff
     , parent_id_name AS channel_parent_pct
     , diff_reg_num_pct
     , diff_open_num_pct
     , diff_assets_num_pct
     , diff_first_assets_num_pct
     , order_flag
FROM t_total
ORDER BY order_flag DESC;
'''


def log_print(func):
    def wrapper(*args, **kwargs):
        logger.info(f"{func.__name__} is starting...")
        result = func(*args, **kwargs)
        logger.info(f"{func.__name__} is finished")
        return result

    return wrapper


def gen_sign(timestamp, secret):
    # 拼接timestamp和secret
    string_to_sign = '{}\n{}'.format(timestamp, secret)
    hmac_code = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()

    # 对结果进行base64处理
    sign = base64.b64encode(hmac_code).decode('utf-8')

    return sign


@log_print
def get_feishu_group_confs():
    group_names_str = "','".join(group_names)
    group_names_str = "'" + group_names_str + "'"
    group_query_sql = f"SELECT group_name,access_token,secret FROM sys_alarm_group_config WHERE group_name IN ({group_names_str})"
    logger.info(f'group_query_sql:{group_query_sql}')
    mysql_cursor.execute(group_query_sql)
    feishu_group_confs = mysql_cursor.fetchall()
    logger.info(f'feishu_group_confs:{feishu_group_confs}')
    return feishu_group_confs


@log_print
def initialize():
    global mysql_conn, mysql_cursor, sr_conn, sr_cursor, execution_date, group_names
    sh_args = parse_args()
    group_names = str(sh_args['group_names']).split('#')
    # 是否window
    if sys.platform != 'win32':
        spark = SparkSession.builder.appName(
            f"ads_sa_data_core_fluctuation_feishu_di-{execution_date}").enableHiveSupport().getOrCreate()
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


@log_print
def parse_args():
    '''
    解析sh传入参数
    :return: 参数字典
    :rtype: dict
    '''
    global execution_date
    if sys.platform == 'win32':
        # args_str = "execution_date=2024-08-21,sr_host=10.73.11.153,sr_port=9030,sr_user=starrocks,sr_password=starrocks,mysql_host=mysql-hk-platbss-uat.hszq8.com,mysql_port=3306,mysql_user=airflow_test,mysql_password=airflow_test,mysql_db=airflow_sahm_test"
        args_str = "execution_date=2024-04-15,sr_host=172.33.69.15,sr_port=9030,sr_user=starrocks,sr_password=starrocks,mysql_host=mysql-ksa-platbss-feature.hszq8.com,mysql_port=3306,mysql_user=onedata_airflow,mysql_password=onedata_airflow,mysql_db=onedata_airflow,group_names=group_promotion_fluctuation#group_common"
    else:
        args_str = sys.argv[1]
    args = args_str.split(',')
    sh_args = {}
    for k in args:
        sh_args[k.split('=')[0]] = k.split('=')[1]
    logger.info(f'sh_args:{sh_args}')
    execution_date = sh_args['execution_date']
    return sh_args


def get_dates_cn(day_type):
    date_obj = datetime.datetime.strptime(execution_date, '%Y-%m-%d')
    curr_date_cn = str(int(date_obj.strftime('%m'))) + '月' + date_obj.strftime('%d') + '日'
    prev_date_obj = date_obj - datetime.timedelta(days=minus_days_dict[day_type])
    prev_date_cn = str(int(prev_date_obj.strftime('%m'))) + '月' + prev_date_obj.strftime('%d') + '日'
    print(f'curr_date_cn:{curr_date_cn}, prev_date_cn:{prev_date_cn}')
    date_compare_cn = '环比' if day_type == 'day' else '同比'
    return curr_date_cn, prev_date_cn, date_compare_cn


def get_rows_tb(day_type) -> List[dict]:
    execution_date_obj = datetime.datetime.strptime(execution_date, '%Y-%m-%d')
    minus_days = minus_days_dict[day_type]
    start_date = (execution_date_obj - datetime.timedelta(days=minus_days)).strftime('%Y-%m-%d')
    value_dict = {
        "start_date": start_date,
        "execution_date": execution_date
    }
    day_sql = Template(day_sql_template).render(value_dict)
    logger.info(f'day_type:{day_type},day_sql:{day_sql}')
    sr_cursor.execute(day_sql)
    rows_tb = sr_cursor.fetchall()
    # 去掉order_flag字段
    for r in rows_tb:
        r.pop('order_flag')
    logger.info(f'day_type:{day_type},rows_tb:{rows_tb}')
    # 如果只有总计，说明没数据
    if len(rows_tb) == 1:
        return []
    else:
        # rows_tb = [{"curr_channel_parent": "Promotion Dept", "curr_reg_num": 1419, "curr_open_num": 580, "curr_assets_num": 568, "curr_first_assets_num": 155, "prev_channel_parent": "Promotion Dept", "prev_reg_num": 1441, "prev_open_num": 485, "prev_assets_num": 285, "prev_first_assets_num": 141, "channel_parent_dod": "Promotion Dept", "reg_num_dod": -2, "open_num_dod": 20, "assets_num_dod": 99, "first_assets_num_dod": 10, "channel_parent_diff": "Promotion Dept", "reg_num_diff": -22, "open_num_diff": 95, "assets_num_diff": 283, "first_assets_num_diff": 14, "channel_parent_pct": "Promotion Dept", "diff_reg_num_pct": 29, "diff_open_num_pct": 100, "diff_assets_num_pct": 46, "diff_first_assets_num_pct": 64,}, {"curr_channel_parent": "Official Resources", "curr_reg_num": 445, "curr_open_num": 210, "curr_assets_num": 226, "curr_first_assets_num": 70, "prev_channel_parent": "Official Resources", "prev_reg_num": 471, "prev_open_num": 210, "prev_assets_num": 129, "prev_first_assets_num": 61, "channel_parent_dod": "Official Resources", "reg_num_dod": -6, "open_num_dod": 0, "assets_num_dod": 75, "first_assets_num_dod": 15, "channel_parent_diff": "Official Resources", "reg_num_diff": -26, "open_num_diff": 0, "assets_num_diff": 97, "first_assets_num_diff": 9, "channel_parent_pct": "Official Resources", "diff_reg_num_pct": 34, "diff_open_num_pct": 0, "diff_assets_num_pct": 16, "diff_first_assets_num_pct": 41,}, {"curr_channel_parent": "Product Team", "curr_reg_num": 69, "curr_open_num": 82, "curr_assets_num": 173, "curr_first_assets_num": 53, "prev_channel_parent": "Product Team", "prev_reg_num": 86, "prev_open_num": 79, "prev_assets_num": 95, "prev_first_assets_num": 58, "channel_parent_dod": "Product Team", "reg_num_dod": -20, "open_num_dod": 4, "assets_num_dod": 82, "first_assets_num_dod": -9, "channel_parent_diff": "Product Team", "reg_num_diff": -17, "open_num_diff": 3, "assets_num_diff": 78, "first_assets_num_diff": -5, "channel_parent_pct": "Product Team", "diff_reg_num_pct": 22, "diff_open_num_pct": 3, "diff_assets_num_pct": 13, "diff_first_assets_num_pct": -23,}, {"curr_channel_parent": "Marketing Dept", "curr_reg_num": 67, "curr_open_num": 81, "curr_assets_num": 290, "curr_first_assets_num": 73, "prev_channel_parent": "Marketing Dept", "prev_reg_num": 79, "prev_open_num": 86, "prev_assets_num": 133, "prev_first_assets_num": 69, "channel_parent_dod": "Marketing Dept", "reg_num_dod": -15, "open_num_dod": -6, "assets_num_dod": 118, "first_assets_num_dod": 6, "channel_parent_diff": "Marketing Dept", "reg_num_diff": -12, "open_num_diff": -5, "assets_num_diff": 157, "first_assets_num_diff": 4, "channel_parent_pct": "Marketing Dept", "diff_reg_num_pct": 16, "diff_open_num_pct": -5, "diff_assets_num_pct": 26, "diff_first_assets_num_pct": 18,}, {"curr_channel_parent": "RM", "curr_reg_num": 1, "curr_open_num": 2, "curr_assets_num": 0, "curr_first_assets_num": 0, "prev_channel_parent": "RM", "prev_reg_num": 0, "prev_open_num": 0, "prev_assets_num": 0, "prev_first_assets_num": 0, "channel_parent_dod": "RM", "reg_num_dod": "-", "open_num_dod": "-", "assets_num_dod": "-", "first_assets_num_dod": "-", "channel_parent_diff": "RM", "reg_num_diff": 1, "open_num_diff": 2, "assets_num_diff": 0, "first_assets_num_diff": 0, "channel_parent_pct": "RM", "diff_reg_num_pct": -1, "diff_open_num_pct": 2, "diff_assets_num_pct": 0, "diff_first_assets_num_pct": 0,}, {"curr_channel_parent": "总计", "curr_reg_num": 2001, "curr_open_num": 955, "curr_assets_num": 1257, "curr_first_assets_num": 351, "prev_channel_parent": "总计", "prev_reg_num": 2077, "prev_open_num": 860, "prev_assets_num": 642, "prev_first_assets_num": 329, "channel_parent_dod": "总计", "reg_num_dod": -0.2, "open_num_dod": 11.3, "assets_num_dod": 96.5, "first_assets_num_dod": 7.8, "channel_parent_diff": "总计", "reg_num_diff": -76, "open_num_diff": 95, "assets_num_diff": 615, "first_assets_num_diff": 22, "channel_parent_pct": "总计", "diff_reg_num_pct": 100, "diff_open_num_pct": 100, "diff_assets_num_pct": 100, "diff_first_assets_num_pct": 100,}    ]
        return rows_tb


def get_rows_feishu(rows_tb, parent_level_cn):
    header_dtl = {
        "curr_channel_parent": f"**{parent_level_cn}渠道**",
        "curr_reg_num": "**注册用户数**",
        "curr_open_num": "**开户用户数**",
        "curr_assets_num": "**入资用户数**",
        "curr_first_assets_num": "**首入资人数**",
        "prev_channel_parent": f"**{parent_level_cn}渠道**",
        "prev_reg_num": "**注册用户数**",
        "prev_open_num": "**开户用户数**",
        "prev_assets_num": "**入资用户数**",
        "prev_first_assets_num": "**首入资人数**",
        "channel_parent_dod": f"**{parent_level_cn}渠道**",
        "reg_num_dod": "**注册用户数**",
        "open_num_dod": "**开户用户数**",
        "assets_num_dod": "**入资用户数**",
        "first_assets_num_dod": "**首入资人数**",
        "channel_parent_diff": f"**{parent_level_cn}渠道**",
        "reg_num_diff": "**注册用户数**",
        "open_num_diff": "**开户用户数**",
        "assets_num_diff": "**入资用户数**",
        "first_assets_num_diff": "**首入资人数**",
        "channel_parent_pct": f"**{parent_level_cn}渠道**",
        "diff_reg_num_pct": "**注册用户数**",
        "diff_open_num_pct": "**开户用户数**",
        "diff_assets_num_pct": "**入资用户数**",
        "diff_first_assets_num_pct": "**首入资人数**"
    }
    # 添加引号
    for row in rows_tb:
        # 总计的环比
        if row['curr_channel_parent'] == '总计':
            for k, v in row.items():
                if k in ['reg_num_dod', 'open_num_dod', 'assets_num_dod', 'first_assets_num_dod', 'reg_num_diff',
                         'open_num_diff', 'assets_num_diff', 'first_assets_num_diff']:
                    #             去掉小数位,四舍五入
                    row[k] = int(f"{float(v):.0f}") if v not in ('总计', '-') else v
        for k, v in row.items():
            # 数值类型添加千分位
            new_v = f"{v:,}" if isinstance(v, int) else str(v)
            is_neg = isinstance(new_v, str) and new_v.startswith('-') and len(new_v) > 1
            # 环比及占比 添加百分号及颜色
            if k in ('reg_num_dod', 'open_num_dod', 'assets_num_dod', 'first_assets_num_dod', 'diff_reg_num_pct',
                     'diff_open_num_pct',
                     'diff_assets_num_pct', 'diff_first_assets_num_pct'):
                if is_neg:
                    row[k] = f"<font color='red'>{new_v}%</font>"
                elif new_v == '-':
                    row[k] = f"<font color='green'>{new_v}</font>"
                else:
                    row[k] = f"<font color='green'>{new_v}%</font>"
            # 差异数量添加颜色
            elif k in ('reg_num_diff', 'open_num_diff', 'assets_num_diff', 'first_assets_num_diff'):
                row[k] = f"<font color='red'>{new_v}</font>" if is_neg else f"<font color='green'>{new_v}</font>"
            else:
                row[k] = str(new_v)
        #         总计行先加粗
        if row['curr_channel_parent'] == '总计':
            for k, v in row.items():
                row[k] = f'**{v}**'
        #                 部门列再加粗
        for k, v in row.items():
            if k.__contains__('channel_parent'):
                row[k] = f'**{v}**'
    rows_feishu = copy.deepcopy(rows_tb)
    rows_feishu.insert(0, header_dtl)
    logger.info(f'rows_feishu:{rows_feishu}')
    return rows_feishu


def get_feishu_element(rows_feishu, day_type):
    curr_date_cn, prev_date_cn, date_compare_cn = get_dates_cn(day_type)
    element = {
        "tag": "table",
        "page_size": 10,
        "row_height": "low",
        "header_style": {
            "text_align": "left",
            "text_size": "heading",
            "background_style": "grey",
            "text_color": "default",
            "bold": True,
            "lines": 1
        },

        "columns": [
            {
                "name": "curr_channel_parent",
                "display_name": f"{curr_date_cn}",
                "data_type": "lark_md",
                "horizontal_align": "left",
                "width": "150px"
            },
            {
                "name": "curr_reg_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "curr_open_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "curr_assets_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "curr_first_assets_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "prev_channel_parent",
                "display_name": f"{prev_date_cn}",
                "data_type": "lark_md",
                "horizontal_align": "left",
                "width": "150px"
            },
            {
                "name": "prev_reg_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "prev_open_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "prev_assets_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "prev_first_assets_num",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "channel_parent_dod",
                "display_name": f"{date_compare_cn}",
                "data_type": "lark_md",
                "horizontal_align": "left",
                "width": "150px"
            },
            {
                "name": "reg_num_dod",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "open_num_dod",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "assets_num_dod",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "first_assets_num_dod",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "channel_parent_diff",
                "display_name": "DIFF",
                "data_type": "lark_md",
                "horizontal_align": "left",
                "width": "150px"
            },
            {
                "name": "reg_num_diff",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "open_num_diff",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "assets_num_diff",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "first_assets_num_diff",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "channel_parent_pct",
                "display_name": "DIFF占比",
                "data_type": "lark_md",
                "horizontal_align": "left",
                "width": "150px"
            },
            {
                "name": "diff_reg_num_pct",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "diff_open_num_pct",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "diff_assets_num_pct",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            },
            {
                "name": "diff_first_assets_num_pct",
                "display_name": " ",
                "data_type": "lark_md",
                "horizontal_align": "right",
                "width": "90px"
            }
        ]
        ,
        "rows": rows_feishu
    }
    return element


def get_table_title_ele(title):
    title = f"**{title}**"
    table_title_ele = {
        "tag": "div",
        "fields": [
            {
                "is_short": True,
                "text": {
                    "tag": "lark_md",
                    "content": title
                }
            }]
    }
    return table_title_ele


def get_card_json():
    elements = []
    for day_type in ['day']:
        title_ele_first_level = get_table_title_ele('一级渠道')
        title_ele_second_level = get_table_title_ele('Media buying的二级渠道')
        rows_tb = get_rows_tb(day_type)
        rows_tb_first_level = []
        rows_tb_second_level = []
        for row in rows_tb:
            parent_level = row['parent_level']
            # 去掉parent_level
            row.pop('parent_level')
            if parent_level == 1:
                rows_tb_first_level.append(row)
            else:
                rows_tb_second_level.append(row)
        rows_feishu_first_level = get_rows_feishu(rows_tb_first_level, '一级')
        rows_feishu_second_level = get_rows_feishu(rows_tb_second_level, '二级')
        element_first_level = get_feishu_element(rows_feishu_first_level, day_type)
        element_second_level = get_feishu_element(rows_feishu_second_level, day_type)
        elements.append(title_ele_first_level)
        elements.append(element_first_level)
        elements.append(title_ele_second_level)
        elements.append(element_second_level)
    # 趋势图
    line_first_level_data = get_line_first_level_data()
    line_second_level_data = get_line_second_level_data()
    line_first_level_ele = get_line_ele(line_first_level_data, '一级渠道首入资用户数趋势图')
    line_second_level_ele = get_line_ele(line_second_level_data, 'Media buying的二级渠道首入资用户数趋势图')
    elements.append(line_first_level_ele)
    elements.append(line_second_level_ele)
    card_json = {
        "config": {
            "width_mode": "fill"  # // 卡片宽度模式。支持 "compact"（紧凑宽度 400px）模式、"fill"（撑满聊天窗口宽度）模式和 "default" 默认模式(宽度上限为 600px)。
        },
        "header": {
            "template": "blue",
            "title": {
                "content": f"【营销组每日数据波动】 日期：{execution_date}",
                "tag": "plain_text"
            }
        },
        "elements": elements
    }
    logger.info(f'card_json:{card_json}')
    return card_json


def send(feishu_group_conf, card_json):
    ## 替换为你的自定义机器人的 webhook 地址。
    secret = feishu_group_conf['secret']
    access_token = feishu_group_conf['access_token']
    #     飞书机器人文档
    # https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot
    # https://open.feishu.cn/open-apis/bot/v2/hook/d1ce98ae-ad6a-4f80-8124-ae08dc4b7b9e
    url = f'https://open.feishu.cn/open-apis/bot/v2/hook/{access_token}'
    logger.info(url)
    # url = "https://open.feishu.cn/open-apis/bot/v2/hook/38a8a97f-9963-458c-b4b4-ce7df8979c81"
    # secret = '11JFjWKiVyOOALDqjUsO3g'
    timestamp = str(round(time.time()))
    sign = gen_sign(timestamp, secret)
    body = json.dumps({
        "timestamp": timestamp,
        "sign": sign, "msg_type": "interactive", "card": card_json
    })
    headers = {"Content-Type": "application/json"}
    #
    res = requests.post(url=url, data=body, headers=headers)
    logger.info(res.request.body)
    logger.info(res.text)


def feishu_send():
    card_json = get_card_json()
    feishu_group_confs = get_feishu_group_confs()
    for feishu_group_conf in feishu_group_confs:
        send(feishu_group_conf, card_json)


def calculate_trend_diff(prev, curr):
    diff = curr - prev
    pct_change = diff / prev * 100
    return diff, pct_change


def get_trend_dict(metric, day_type, trend):
    compare_type_cn = '环比前日' if day_type == 'day' else '同比上周'
    diff_num = int(trend[f'{metric}_num_diff']) if len(trend) > 0 else 0
    trend_desc = ''
    is_plus = '+' if diff_num > 0 else '-'
    if len(trend) == 0 or str(trend[f'{metric}_num_dod']) == '-':
        if diff_num > 0:
            trend_desc = f"**- {metric_cn_dict[metric]}** {compare_type_cn}上升 **-%（+{diff_num}人）**"
        elif diff_num == 0:
            trend_desc = f"**- {metric_cn_dict[metric]}** {compare_type_cn}持平 **-%{diff_num}人**"
        elif diff_num < 0:
            trend_desc = f"**- {metric_cn_dict[metric]}** {compare_type_cn}下降 **-%（{diff_num}人）**"
        trend_dict = {'trend_flag': is_plus, 'trend_desc': trend_desc}
        return trend_dict
    pct_change = float(trend[f'{metric}_num_dod'])
    is_plus = '+' if pct_change > 0 else ''
    compare_result_cn = '上升' if pct_change > 0 else '下降'
    if 1 > abs(pct_change) > 0:
        trend_desc = f"**- {metric_cn_dict[metric]}** {compare_type_cn}持平 **{is_plus}{pct_change:.1f}%（{is_plus}{diff_num}人）**"
    elif abs(pct_change) == 0:
        trend_desc = f"**- {metric_cn_dict[metric]}** {compare_type_cn}持平 **{is_plus}{pct_change:.0f}%（{diff_num}人）**"
    elif abs(pct_change) >= 1:
        trend_desc = f"**- {metric_cn_dict[metric]}** {compare_type_cn}{compare_result_cn} **{is_plus}{pct_change:.0f}%（{is_plus}{diff_num}人）**"
    elif abs(pct_change) < 0:
        # 百分比小于0时 保留一位小数
        trend_desc = f"** - {metric_cn_dict[metric]}** {compare_type_cn}{compare_result_cn} **{is_plus}{pct_change:.1f}%（{is_plus}{diff_num}人）**"
    trend_dict = {'trend_flag': is_plus, 'trend_desc': trend_desc}
    return trend_dict


def get_metrics_departments_data(rows):
    metrics_departments_data = {}
    for row in rows:
        # 总计不要
        if row['curr_channel_parent'] == '总计':
            continue
        for m in metric_list:
            dept_value = {
                'curr_channel_parent': row['curr_channel_parent'],
                f'diff_{m}_num_pct': row[f'diff_{m}_num_pct']
                , f'{m}_num_diff': row[f'{m}_num_diff']
            }
            if m in metrics_departments_data.keys():
                metrics_departments_data[m].append(dept_value)
            else:
                metrics_departments_data[m] = [dept_value]
    print(f'metrics_departments_data:{metrics_departments_data}')
    return metrics_departments_data


def get_drive_data(departments_data, metric, trend_flag):
    drive_summary = '，'
    diff_num_sum = 0
    dept_list = []
    for dept in departments_data:
        logger.info(f'dept:{dept}')
        curr_channel_parent = dept[f'curr_channel_parent']
        print(f'curr_channel_parent:{curr_channel_parent}')
        diff_pct = dept[f'diff_{metric}_num_pct']
        diff_num = dept[f'{metric}_num_diff']
        print(f'diff_pct:{diff_pct}')
        if diff_pct == '-':
            drive_summary = f"，主要是**{dept_list}**带来 **{trend_flag}{diff_num_sum}人**，"
        elif int(diff_pct) >= 50:
            diff_num_sum += int(diff_num)
            dept_list.append(curr_channel_parent)
            depts_str = '、'.join(dept_list)
            drive_summary = f"，主要是**{depts_str}**带来 **{trend_flag}{diff_num_sum}人**，"
    #         去掉结尾，
    drive_summary = drive_summary[:-1]
    return drive_summary


def generate_report_ele(rows_tb, day_type):
    report_ele = {
        "tag": "div",
        "fields": [
            {
                "is_short": True,
                "text": {
                    "tag": "lark_md",
                    "content": ''
                }
            }]
    }
    return report_ele


def get_line_first_level_data():
    execution_date_obj = datetime.datetime.strptime(execution_date, '%Y-%m-%d')
    start_date = (execution_date_obj - datetime.timedelta(days=14)).strftime('%Y-%m-%d')
    value_dict = {
        "start_date": start_date,
        "execution_date": execution_date
    }
    line_sql = Template(line_first_level_sql_template).render(value_dict)
    sr_cursor.execute(line_sql)
    rows_tb_line: List[dict] = sr_cursor.fetchall()
    print(f'rows_tb_line:{rows_tb_line}')
    # rows_tb_line = [
    #     {"init_date": "2024-08-04", "reg_num": 2180, "open_num": 1120, "assets_num": 1987, "first_assets_num": 440},
    #     {"init_date": "2024-08-05", "reg_num": 2568, "open_num": 1203, "assets_num": 3028, "first_assets_num": 527},
    #     {"init_date": "2024-08-06", "reg_num": 2751, "open_num": 1209, "assets_num": 2597, "first_assets_num": 634},
    #     {"init_date": "2024-08-07", "reg_num": 2284, "open_num": 1105, "assets_num": 2026, "first_assets_num": 478},
    #     {"init_date": "2024-08-08", "reg_num": 2261, "open_num": 822, "assets_num": 1855, "first_assets_num": 420},
    #     {"init_date": "2024-08-09", "reg_num": 2236, "open_num": 784, "assets_num": 789, "first_assets_num": 237},
    #     {"init_date": "2024-08-10", "reg_num": 1996, "open_num": 649, "assets_num": 554, "first_assets_num": 260},
    #     {"init_date": "2024-08-11", "reg_num": 2176, "open_num": 820, "assets_num": 1275, "first_assets_num": 329},
    #     {"init_date": "2024-08-12", "reg_num": 2171, "open_num": 788, "assets_num": 1865, "first_assets_num": 443},
    #     {"init_date": "2024-08-13", "reg_num": 2177, "open_num": 1317, "assets_num": 1598, "first_assets_num": 419},
    #     {"init_date": "2024-08-14", "reg_num": 2332, "open_num": 1035, "assets_num": 1620, "first_assets_num": 448},
    #     {"init_date": "2024-08-15", "reg_num": 1968, "open_num": 789, "assets_num": 1628, "first_assets_num": 383},
    #     {"init_date": "2024-08-16", "reg_num": 2010, "open_num": 779, "assets_num": 997, "first_assets_num": 306},
    #     {"init_date": "2024-08-17", "reg_num": 2077, "open_num": 860, "assets_num": 642, "first_assets_num": 329},
    #     {"init_date": "2024-08-18", "reg_num": 2001, "open_num": 955, "assets_num": 1257, "first_assets_num": 351}]
    line_data = []
    for row in rows_tb_line:
        line_data.append({"x": row["init_date"], "type": "Ad-Network", "y": row["ad_network_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "App & Site", "y": row["app_site_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Internal Usage", "y": row["internal_usage_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "KOL", "y": row["kol_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Media Buying", "y": row["media_buying_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Social Media Ads", "y": row["social_media_ads_first_asset_cnt"]})
        print(f'line_data:{line_data}')
    return line_data


def get_line_second_level_data():
    execution_date_obj = datetime.datetime.strptime(execution_date, '%Y-%m-%d')
    start_date = (execution_date_obj - datetime.timedelta(days=14)).strftime('%Y-%m-%d')
    value_dict = {
        "start_date": start_date,
        "execution_date": execution_date
    }
    line_sql = Template(line_second_level_sql_template).render(value_dict)
    sr_cursor.execute(line_sql)
    rows_tb_line: List[dict] = sr_cursor.fetchall()
    print(f'rows_tb_line:{rows_tb_line}')
    # rows_tb_line = [
    #     {"init_date": "2024-08-04", "reg_num": 2180, "open_num": 1120, "assets_num": 1987, "first_assets_num": 440},
    #     {"init_date": "2024-08-05", "reg_num": 2568, "open_num": 1203, "assets_num": 3028, "first_assets_num": 527},
    #     {"init_date": "2024-08-06", "reg_num": 2751, "open_num": 1209, "assets_num": 2597, "first_assets_num": 634},
    #     {"init_date": "2024-08-07", "reg_num": 2284, "open_num": 1105, "assets_num": 2026, "first_assets_num": 478},
    #     {"init_date": "2024-08-08", "reg_num": 2261, "open_num": 822, "assets_num": 1855, "first_assets_num": 420},
    #     {"init_date": "2024-08-09", "reg_num": 2236, "open_num": 784, "assets_num": 789, "first_assets_num": 237},
    #     {"init_date": "2024-08-10", "reg_num": 1996, "open_num": 649, "assets_num": 554, "first_assets_num": 260},
    #     {"init_date": "2024-08-11", "reg_num": 2176, "open_num": 820, "assets_num": 1275, "first_assets_num": 329},
    #     {"init_date": "2024-08-12", "reg_num": 2171, "open_num": 788, "assets_num": 1865, "first_assets_num": 443},
    #     {"init_date": "2024-08-13", "reg_num": 2177, "open_num": 1317, "assets_num": 1598, "first_assets_num": 419},
    #     {"init_date": "2024-08-14", "reg_num": 2332, "open_num": 1035, "assets_num": 1620, "first_assets_num": 448},
    #     {"init_date": "2024-08-15", "reg_num": 1968, "open_num": 789, "assets_num": 1628, "first_assets_num": 383},
    #     {"init_date": "2024-08-16", "reg_num": 2010, "open_num": 779, "assets_num": 997, "first_assets_num": 306},
    #     {"init_date": "2024-08-17", "reg_num": 2077, "open_num": 860, "assets_num": 642, "first_assets_num": 329},
    #     {"init_date": "2024-08-18", "reg_num": 2001, "open_num": 955, "assets_num": 1257, "first_assets_num": 351}]
    line_data = []
    for row in rows_tb_line:
        line_data.append({"x": row["init_date"], "type": "Google SEM Ads", "y": row["google_sem_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Facebook Ads", "y": row["facebook_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Twitter Ads", "y": row["twitter_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Snapchat Ads", "y": row["snapchat_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Apple Search Ads", "y": row["apple_search_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Bing Ads", "y": row["bing_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Yahoo Ads", "y": row["yahoo_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Bigo Ads", "y": row["bigo_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Petal Ads", "y": row["petal_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "TikTok Ads", "y": row["tiktok_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Linkedin Ads", "y": row["linkedin_ads_first_asset_cnt"]})
        line_data.append({"x": row["init_date"], "type": "Google UAC Ads", "y": row["google_uac_ads_first_asset_cnt"]})

        print(f'line_data:{line_data}')
    return line_data


def get_line_ele(line_data, title: str):
    line_ele = {
        "tag": "chart",
        "chart_spec": {
            "type": "common",
            "title": {
                "text": title
            },
            "data": [
                {
                    "values": line_data
                }
            ],
            "series": [
                {
                    "type": "line",
                    "dataIndex": 0,
                    "label": {
                        "visible": False
                    },
                    "seriesField": "type",
                    "xField": "x",
                    "yField": "y"
                }
            ],
            "axes": [
                {
                    "orient": "bottom"
                },
                {
                    "orient": "left"
                }
            ],
            "legends": {
                "visible": True,
                "orient": "bottom"
            }
        }
    }
    return line_ele


def get_beyond_dept(pct_dict: dict):
    beyond_dept_dict = {}
    for k1, v1 in pct_dict.items():
        is_beyond = True
        for k2, v2 in pct_dict.items():
            if v1 == v2:
                continue
            if v1 - v2 < 20:
                is_beyond = False
        if is_beyond:
            beyond_dept_dict[k1] = v1
    print(f'beyond_dept_dict:{beyond_dept_dict}')


def main():
    initialize()
    feishu_send()


if __name__ == '__main__':
    main()

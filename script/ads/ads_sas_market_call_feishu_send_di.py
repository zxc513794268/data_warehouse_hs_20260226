import enum
from datetime import datetime, timedelta
from jinja2 import Template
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


class GlobalVar():
    """
    全局变量
    """

    def __init__(self, execution_date):
        self.execution_date = execution_date

    def __str__(self):
        return f"execution_date: {self.execution_date}"


# 获取前天时间

mysql_conn: Connection
mysql_cursor: Cursor
sr_conn: Connection
sr_cursor: Cursor
globalVar: GlobalVar

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("root")

query_sql = '''
 WITH tmp_first AS (SELECT member_id, assets_in_time FROM sahm_dws.dws_sas_pub_user_first_data_df)
   , tmp_call_in_assets AS (SELECT member_id
                                 , call_owner
                                 , call_status
                                 , is_called
                                 , is_answer
                                 , is_first_in_after_answer
                                 , updated_time
                            FROM (SELECT tsk.member_id
                                       , tsk.call_owner
                                       , IF(call_status IN (2, 3) AND fst.assets_in_time IS NOT NULL AND
                                            fst.assets_in_time > updated_time, 1,
                                            0)                           AS is_first_in_after_answer -- 是否接听后首入资
                                       , IF(call_status IN (2, 3), 1, 0) AS is_answer                -- 是否接听
                                       , IF(call_status != 0, 1, 0)      AS is_called                -- 是否呼叫
                                       , call_status
                                       , updated_time
                                  FROM (SELECT member_id
                                             , call_owner
                                             , call_status
                                             , updated_time
                                        FROM sahm_dwd.dwd_sa_mkt_call_task_item_info_df
                                        WHERE SUBSTR(updated_time, 1, 10) >= '{{start_date}}'
                                          AND SUBSTR(updated_time, 1, 10) <= '{{end_date}}') tsk
                                           LEFT JOIN tmp_first fst
                                                     ON tsk.member_id = fst.member_id) t1)
SELECT dtl.call_owner
     , dtl.called_cnt_owner
     , dtl.answer_cnt_owner
     , dtl.first_in_assets_cnt_after_answer_owner
     , smr.called_cnt
     , smr.answer_cnt
     , smr.answer_pct
     , smr.first_in_assets_cnt_after_answer
     , smr.answer_first_in_assets_pct
FROM (SELECT call_owner
           , first_in_assets_cnt_after_answer_owner -- 首入资人数
           , answer_cnt_owner                       -- 接听人数
           , called_cnt_owner                       -- 呼叫人数
      FROM (SELECT call_owner
                 , COUNT(DISTINCT `if`(is_called = 1, member_id, NULL))                AS called_cnt_owner                       -- 呼叫人数
                 , COUNT(DISTINCT `if`(is_answer = 1, member_id, NULL))                AS answer_cnt_owner                       -- 接听人数
                 , COUNT(DISTINCT `if`(is_first_in_after_answer = 1, member_id, NULL)) AS first_in_assets_cnt_after_answer_owner -- 接听首入资用户数
            FROM tmp_call_in_assets t1
            GROUP BY call_owner) t2) dtl
         CROSS JOIN
     (SELECT first_in_assets_cnt_after_answer                                                                   -- 首入资人数
           , answer_cnt                                                                                   -- 接听人数
           , called_cnt                                                                                   -- 呼叫人数
           , ROUND(IF(called_cnt = 0, 0, answer_cnt / called_cnt * 100), 2) AS answer_pct                 -- 接听率
           , ROUND(IF(answer_cnt = 0, 0, first_in_assets_cnt_after_answer / answer_cnt * 100),
                   2)                                                       AS answer_first_in_assets_pct -- 接听首入资率
      FROM (SELECT COUNT(DISTINCT `if`(is_first_in_after_answer = 1, member_id, NULL)) AS first_in_assets_cnt_after_answer -- 接听首入资用户数
                 , COUNT(DISTINCT `if`(is_answer = 1, member_id, NULL))                AS answer_cnt                 -- 接听人数
                 , COUNT(DISTINCT `if`(is_called = 1, member_id, NULL))                AS called_cnt                 -- 呼叫人数
            FROM tmp_call_in_assets t1) t2) smr;
'''


class DateType(enum.Enum):
    DAY = 'day'
    WEEK = 'week'
    MONTH = 'month'
    FULL = 'full'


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
    if sys.platform == 'win32':
        args_str = "execution_date=2025-04-19,sr_host=172.33.69.15,sr_port=9030,sr_user=starrocks,sr_password=starrocks,mysql_host=mysql-hk-platbss-uat.hszq8.com,mysql_port=3306,mysql_user=airflow_test,mysql_password=airflow_test,mysql_db=airflow_sahm_test"
    else:
        args_str = sys.argv[1]
    args = args_str.split(',')
    sh_args = {}
    for k in args:
        sh_args[k.split('=')[0]] = k.split('=')[1]
    print(sh_args)
    global globalVar
    globalVar = GlobalVar(sh_args['execution_date'])
    return sh_args


@log_print
def get_feishu_group_conf():
    mysql_cursor.execute("SELECT group_name,access_token,secret,mark FROM sys_alarm_group_config WHERE group_name='group_telemarket'")
    rs = mysql_cursor.fetchone()
    feishu_group_conf = {'secret': rs['secret'], 'access_token': rs['access_token'], 'mark': rs['mark']}
    logger.info(f'feishu_group_conf:{feishu_group_conf}')
    return feishu_group_conf


def get_curr_week_first_date(execution_date):
    # 判断日期在该周的索引位置index
    index_of_week = datetime.strptime(execution_date, '%Y-%m-%d').weekday()
    # 获取上周日日期
    if index_of_week == 6:
        week_first_date = execution_date
    else:
        week_first_date = (datetime.strptime(execution_date, '%Y-%m-%d') - timedelta(days=index_of_week + 1)).strftime('%Y-%m-%d')
    logger.info(f"curr_week_date_range:{week_first_date}->{execution_date}")
    return week_first_date


@log_print
def initialize():
    global mysql_conn, mysql_cursor, sr_conn, sr_cursor, sh_args
    sh_args = parse_args()
    execution_date = sh_args['execution_date']
    if sys.platform != 'win32':
        spark = SparkSession.builder.appName(f"ads_sas_market_call_feishu_send_di-{execution_date}").enableHiveSupport().getOrCreate()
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
        #{
        #    "tag": "column_set",
        #    "flex_mode": "none",
        #    "background_style": "grey",
        #    "columns": []
        #},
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
    feishu_data = render_feishu_data(secret, elements_data)
    #     飞书机器人文档
    # https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot
    # https://open.feishu.cn/open-apis/bot/v2/hook/d1ce98ae-ad6a-4f80-8124-ae08dc4b7b9e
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


from collections import defaultdict
from datetime import datetime, timedelta


def render_report_template(data, title):
    """
    转换数据为指定格式的报告
    :param title:
    :type title:
    :param data: 原始数据列表
    :return: 格式化的报告字符串
    """
    if data is None or len(data) == 0:
        # 准备空数据的渲染数据
        render_data = {
            'title': title,
            'called_cnt': 0,
            'answer_cnt': 0,
            'first_in_assets_cnt_after_answer': 0,
            'answer_pct': 0,
            'answer_first_in_assets_pct': 0,
            'name_cnt_called': '',
            'name_cnt_answer': '',
            'name_cnt_in': ''
        }
    else:
        # 获取总体数据（从第一条记录获取，因为CROSS JOIN后每条记录都有相同的总数据）
        value_dict = {
            'called_cnt': data[0]['called_cnt'],
            'answer_cnt': data[0]['answer_cnt'],
            'first_in_assets_cnt_after_answer': data[0]['first_in_assets_cnt_after_answer'],
            'answer_pct': data[0]['answer_pct'],
            'answer_first_in_assets_pct': data[0]['answer_first_in_assets_pct']
        }

        # 构建个人数据列表
        name_cnt_called = []
        name_cnt_answer = []
        name_cnt_in = []

        # 统计每个电销的数据并排序
        sorted_data = sorted(data, key=lambda x: x['called_cnt_owner'], reverse=True)
        for item in sorted_data:
            if item['called_cnt_owner'] > 0:
                name_cnt_called.append(f"**•** {item['call_owner']}:{item['called_cnt_owner']}")

        sorted_data = sorted(data, key=lambda x: x['answer_cnt_owner'], reverse=True)
        for item in sorted_data:
            if item['answer_cnt_owner'] > 0:
                name_cnt_answer.append(f"**•** {item['call_owner']}:{item['answer_cnt_owner']}")

        sorted_data = sorted(data, key=lambda x: x['first_in_assets_cnt_after_answer_owner'], reverse=True)
        for item in sorted_data:
            if item['first_in_assets_cnt_after_answer_owner'] > 0:
                name_cnt_in.append(f"**•** {item['call_owner']}:{item['first_in_assets_cnt_after_answer_owner']}")
        # 准备渲染数据
        render_data = {
            'title': title,
            'called_cnt': value_dict['called_cnt'],
            'answer_cnt': value_dict['answer_cnt'],
            'first_in_assets_cnt_after_answer': value_dict['first_in_assets_cnt_after_answer'],
            'answer_pct': value_dict['answer_pct'],
            'answer_first_in_assets_pct': value_dict['answer_first_in_assets_pct'],
            'name_cnt_called': '\n'.join(name_cnt_called),
            'name_cnt_answer': '\n'.join(name_cnt_answer),
            'name_cnt_in': '\n'.join(name_cnt_in)
        }
    # 使用模板生成报告
    template = '''**{{title}}**
Number of Callers: {{called_cnt}}
{{name_cnt_called}}

Number of Answer: {{answer_cnt}}
{{name_cnt_answer}}

Number of First Deposit: {{first_in_assets_cnt_after_answer}}
{{name_cnt_in}}

Call Answering Rate: {{answer_pct}}%
Call Deposit Rate: {{answer_first_in_assets_pct}}%'''
    logger.info(f'render_data:{render_data}')
    result = Template(template).render(render_data)
    logger.info(f'渲染后result:{result}')
    return result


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
    print(f'start_date:{start_date},end_date:{end_date}')
    print('sql_render:', sql_render)
    sr_cursor.execute(sql_render)
    rs = sr_cursor.fetchall()
    logger.info(f'数据量:{len(rs)}')
    return rs


@log_print
def key_transfer(value_dic: dict, date_type: enum.Enum):
    new_value_dict = {}
    for k, v in value_dic.items():
        new_key = k + '_' + date_type.value
        new_value_dict[new_key] = v
    value_dic.clear()
    value_dic.update(new_value_dict)


@log_print
def key_transfer(value_dic: dict, date_type: enum.Enum):
    new_value_dict = {}
    for k, v in value_dic.items():
        new_key = k + '_' + date_type.value
        new_value_dict[new_key] = v
    value_dic.clear()
    value_dic.update(new_value_dict)


@log_print
def close_conn():
    mysql_cursor.close()
    mysql_conn.close()
    sr_cursor.close()
    sr_conn.close()


def thousand_separator(value_dict: dict):
    for k, v in value_dict.items():
        if k.__contains__('_pct') is False and k.__contains__('_title') is False:
            print(f'{k}:{v}')
            value_dict[k] = f'{v:,}'


@log_print
def judge_is_sa_trade_date(report_date):
    sql = f"select trade_date from  sahm_dim.dim_sa_pub_trade_date_df where trade_date='{report_date}' and sa_trade_status=1 limit 1"
    logger.info(f'判断{report_date}是否是沙股交易日sql:{sql}')
    sr_cursor.execute(sql)
    rs = sr_cursor.fetchone()
    if rs:
        is_sa_trade_date = True
        logger.info(f'{report_date}是沙股交易日')
    else:
        is_sa_trade_date = False
        logger.info(f'{report_date}不是沙股交易日')
    return is_sa_trade_date


@log_print
def get_prev_trade_date(report_date):
    sql = f"select trade_date from  sahm_dim.dim_sa_pub_trade_date_df where trade_date<'{report_date}' and sa_trade_status=1 order by trade_date desc limit 1"
    print(f'获取上一个沙股交易日sql:{sql}')
    sr_cursor.execute(sql)
    rs = sr_cursor.fetchone()
    prev_trade_date = rs['trade_date']
    prev_trade_date = datetime.strftime(prev_trade_date, '%Y-%m-%d')
    print(f'{report_date}的上一个交易日:{prev_trade_date}')
    return prev_trade_date


@log_print
def main():
    initialize()
    # 播报日期即execution_date第二天
    report_date = (datetime.strptime(globalVar.execution_date, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
    execution_date = globalVar.execution_date
    # 播报当天是交易日才播报，播报上一个交易日数据
    is_sa_trade_date = judge_is_sa_trade_date(report_date)
    prev_trade_date = get_prev_trade_date(report_date)
    print(f'prev_trade_date:{prev_trade_date}')
    week_first_date = get_curr_week_first_date(execution_date)
    # 日的只统计上个上个交易日的
    day_value = get_stat_value(query_sql, prev_trade_date, prev_trade_date)
    week_value = get_stat_value(query_sql, week_first_date, execution_date)
    month_first_date = execution_date[0:7] + '-01'
    month_value = get_stat_value(query_sql, month_first_date, execution_date)
    full_value = get_stat_value(query_sql, '2024-02-06', execution_date)

    # 4/14
    day_title = "[Yesterday's Situation] " + datetime.strptime(prev_trade_date, "%Y-%m-%d").strftime("%m/%d")
    week_title = "[Cumulative Situation of the Week] " + datetime.strptime(week_first_date, "%Y-%m-%d").strftime("%m/%d") + '~' + datetime.strptime(
        execution_date, "%Y-%m-%d").strftime("%m/%d")
    month_title = "[Cumulative Situation of the Month] " + datetime.strptime(month_first_date, "%Y-%m-%d").strftime(
        "%m/%d") + '~' + datetime.strptime(execution_date, "%Y-%m-%d").strftime("%m/%d")
    full_title = "[Cumulative Situation up to the Present] 2024/02/06~" + datetime.strptime(execution_date, "%Y-%m-%d").strftime("%Y/%m/%d")
    feishu_content_day = render_report_template(day_value, day_title)
    feishu_content_week = render_report_template(week_value, week_title)
    feishu_content_month = render_report_template(month_value, month_title)
    feishu_content_full = render_report_template(full_value, full_title)
    logger.info(f'feishu_content_day:{feishu_content_day}')
    logger.info(f'feishu_content_week:{feishu_content_week}')
    logger.info(f'feishu_content_month:{feishu_content_month}')
    logger.info(f'feishu_content_full:{feishu_content_full}')
    # 日的播报，只有当天是交易日才播报上个交易日的数据
    if is_sa_trade_date:
        send_to_feishu(feishu_content_day)
    # 只有周日才播报周数据
    if datetime.strptime(report_date, "%Y-%m-%d").weekday() == 6:
        feishu_content_week_send = feishu_content_week + '\n\n' + feishu_content_month + '\n\n' + feishu_content_full
        send_to_feishu(feishu_content_week_send)
    # 每月1号发送月数据
    if datetime.strptime(report_date, "%Y-%m-%d").day == 1:
        feishu_content_month_send = feishu_content_month + '\n\n' + feishu_content_full
        send_to_feishu(feishu_content_month_send)
    close_conn()


if __name__ == '__main__':
    main()

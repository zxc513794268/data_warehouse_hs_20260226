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
    mysql_cursor.execute("SELECT group_name,access_token,secret FROM sys_alarm_group_config WHERE group_name='group_core_loss'")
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

    # access_token = '4847bc6d-27f3-4422-88ea-8ef654b2988f'
    # secret = 'qLcG90i3vmiD5Gm8qbkkVc'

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


@log_print
def render_template(day_value_all_dict, value_dict):

    full_acc_template = '''**【每日流失数据同步】**
**日期：{{execution_date}}**
'''

    #####################昨日数据
    huoke_template_yesterday = '''
**二、昨日概览**
流失人数 **{{day_loss_cnt_day}}**人，出资总额 **{{day_loss_balance_day}}**美元，人均出资金额 **{{day_loss_balance_avg_day}}**美元
新增流失人数 **{{add_day_loss_cnt_day}}**人，出资总额 **{{add_day_loss_balance_day}}**美元，人均出资金额 **{{add_day_loss_balance_avg_day}}**美元
'''

    huoke_template_first_day = '''
**一、当月数据**
流失人数 **{{day_loss_cnt_day}}**人，出资总额 **{{day_loss_balance_day}}**美元，人均出资金额 **{{day_loss_balance_avg_day}}**美元
新增流失人数 **{{add_day_loss_cnt_day}}**人，出资总额 **{{add_day_loss_balance_day}}**美元，人均出资金额 **{{add_day_loss_balance_avg_day}}**美元
'''

    day_template = huoke_template_yesterday
    day_render = Template(day_template).render(value_dict)
    print(f'day_render:{day_render}')
    month_template_title_not_first_day = '\n**一、当月数据**'
    month_template_content_not_first_day = '''
流失人数 **{{mon_loss_cnt_month}}**人，出资总额 **{{mon_loss_balance_month}}**美元，人均出资金额 **{{mon_loss_balance_avg_month}}**美元
新增流失人数 **{{add_mon_loss_cnt_month}}**人，出资总额 **{{add_mon_loss_balance_month}}**美元，人均出资金额 **{{add_mon_loss_balance_avg_month}}**美元
'''
    month_template_not_first_day = month_template_title_not_first_day + month_template_content_not_first_day
    month_template = month_template_not_first_day if first_date != execution_date else (huoke_template_first_day)
    month_render = Template(month_template).render(value_dict)

    full_acc_render = Template(full_acc_template).render(value_dict)
    print(f'full_acc_render:{full_acc_render}')
    print(f'month_render:{month_render}')
    # 月初首日累计模板 统计上个月累计数据
    acc_month_template_last_month = month_template_content_not_first_day.replace('_month', '_last_month')
    acc_month_template_last_month = '**\n三、{{last_month_th}}月累计**' + acc_month_template_last_month
    last_month_render = Template(acc_month_template_last_month).render(value_dict)
    print(f'last_month_render:{last_month_render}')


    indicator_measure = '''
*口径说明：
1.流失人数、出资金额定义：当月/当日有出资且当月月末/当日期末资产<10SAR（如果当月还未结束则获取到最新日）的人数及其对应在当月/当日的出资金额。
2.新增流失人数、出资金额定义：当月/当日首入资的用户在当月/当日有出资且当月月未/当日资产<10SAR（如果当月还未结束则获取到最新日）的人数及其对应在当月/当日的出资金额*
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

    loss_month_value = get_stat_value(loss_sql, execution_date, execution_date) # 当月取执行日期
    print(f"loss_month_value:{loss_month_value}")
    month_value_dict = {**loss_month_value}
    key_transfer(month_value_dict, DateType.MONTH)

    # 上个月累计数据
    if send_last_month_bool:
        start_date_last_month = (datetime.strptime(f"{execution_date[:7]}-01", '%Y-%m-%d') - relativedelta(months=1)).strftime('%Y-%m-%d')
        end_date_last_month = (datetime.strptime(first_date, '%Y-%m-%d') - relativedelta(days=1)).strftime('%Y-%m-%d')
        loss_month_value_last_month = get_stat_value(loss_sql, end_date_last_month, end_date_last_month) # 上月取上月最后一天
        month_value_dict_last_month = {**loss_month_value_last_month}
        key_transfer(month_value_dict_last_month, DateType.LAST_MONTH)
        month_value_dict.update(month_value_dict_last_month)

    loss_day_value = get_stat_value(loss_sql, execution_date, execution_date) # 当天取执行日期
    day_value_dict = {**loss_day_value}
    key_transfer(day_value_dict, DateType.DAY)

    loss_us_day_value = get_stat_value(loss_sql, last_us_trade_date, last_us_trade_date) # 上个美股交易日取上个美股交易日
    us_day_value_dict = {**loss_us_day_value}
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

from airflow.models import Variable
from airflow.hooks.mysql_hook import MySqlHook
import requests
import time
import hmac
import hashlib
import base64
import logging

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("root")


def log_print(func):
    def wrapper(*args, **kwargs):
        logger.info(f"{func.__name__} is starting...")
        result = func(*args, **kwargs)
        logger.info(f"{func.__name__} is finished")
        return result

    return wrapper


def get_feishu_group_conf(group_name):
    hook = MySqlHook(mysql_conn_id='airflow_db')
    feishu_conf_sql = f"SELECT access_token,secret FROM sys_alarm_group_config WHERE group_name='{group_name}';"
    print('feishu_conf_sql', feishu_conf_sql)
    with hook.get_cursor() as cur:
        cur.execute(feishu_conf_sql)
        result = cur.fetchone()
        print(result)
        access_token, secret = result
        return access_token, secret


@log_print
def render_feishu_elements_data(feishu_content, at_dict=None):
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
    if at_dict:
        elements.append(at_dict)
    logger.debug(f'elements:{elements}')
    return elements


@log_print
def gen_sign(timestamp, secret):
    # 拼接timestamp和secret
    string_to_sign = '{}\n{}'.format(timestamp, secret)
    hmac_code = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()

    # 对结果进行base64处理
    sign = base64.b64encode(hmac_code).decode('utf-8')

    return sign


@log_print
def render_feishu_data(secret, elements_data, title, msg_level: str):
    timestamp = str(round(time.time()))
    sign = gen_sign(timestamp, secret)
    data = {
        "timestamp": timestamp,
        "sign": sign,
        "msg_type": "interactive",
        "card": {
            "elements": elements_data,
            "header": {
                "template": "turquoise" if msg_level.upper() == 'INFO' else "red",
                "title": {
                    "content": title,
                    "tag": "plain_text"
                }
            }
        }
    }
    logger.info(f"feishu data {data}")
    return data


# 机器人消息通知
@log_print
def send_to_feishu(feishu_conf: dict):
    print(f'conf:{feishu_conf}')
    title = feishu_conf['title']
    feishu_content = feishu_conf['feishu_content']
    group_name = feishu_conf['group_name']
    msg_level = feishu_conf['msg_level']
    at_dict = feishu_conf.get('at_dict')
    access_token, secret = get_feishu_group_conf(group_name)
    elements_data = render_feishu_elements_data(feishu_content, at_dict)
    # title = '沙特核心指标'
    feishu_data = render_feishu_data(secret, elements_data, title, msg_level)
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

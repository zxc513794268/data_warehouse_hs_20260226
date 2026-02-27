import datetime
import json
import logging
import requests
import time
import hmac
import hashlib
import base64

from airflow.hooks.mysql_hook import MySqlHook

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("root")

mysql_hook: MySqlHook
feishu_group_conf = {}
open_id_dict = {}


class AlarmConf:
    def __init__(self, curr_env, data_date, data_type, alarm_recipients, alarm_flag,
                 style_conf_list):
        self.curr_env = curr_env
        self.data_date = data_date
        self.data_type = data_type
        self.alarm_recipients = alarm_recipients
        self.alarm_flag = alarm_flag
        self.style_conf_list = style_conf_list


def log_print(func):
    def wrapper(*args, **kwargs):
        logger.info(f"{func.__name__} is starting...")
        result = func(*args, **kwargs)
        logger.info(f"{func.__name__} is finished")
        return result

    return wrapper


@log_print
def get_tenant_access_token(app_id, app_secret):
    '''
    获取tenant_access_token
    :param app_id: 应用ID
    :type app_id: str
    :param app_secret: 应用秘钥
    :type app_secret: str
    :return: tenant_access_token
    :rtype: str
    -- 使用应用机器人发送卡片消息 --api调试
https://open.feishu.cn/document/server-docs/im-v1/message/create?appId=cli_a4745b67a37a100e
    '''
    tenant_url = 'https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal'
    tenant_headers = {
        'Content-Type': 'application/json; charset=utf-8'
    }
    tenant_payload = {
        'app_id': app_id,
        'app_secret': app_secret
    }
    tenant_resp = requests.post(tenant_url, headers=tenant_headers, data=json.dumps(tenant_payload)).json()
    tenant_code = tenant_resp['code']
    if tenant_code == 0:
        tenant_access_token = tenant_resp['tenant_access_token']
        expire = tenant_resp['expire']
        print(f'获取tenant_access_token成功,tenant_access_token:{tenant_access_token},expire:{expire}')
        return tenant_access_token
    else:
        print(f'获取tenant_access_token失败,{tenant_resp}')
        return None


# 发送消息文档
# https://open.feishu.cn/document/server-docs/im-v1/message/create?appId=cli_a4745b67a37a100e
@log_print
def send_to_feishu_app(open_id, elements_data: list, title, alarm_flag):
    content = {
        'config': {'wide_screen_mode': True}, 'elements': elements_data,
        'header': {
            "template": "turquoise" if alarm_flag == 0 else "red", 'title': {'content': title, 'tag': 'plain_text'}
        }
    }
    payload = {
        'receive_id': open_id,
        'content': json.dumps(content),
        'msg_type': 'interactive'
    }

    app_id = 'cli_a4745b67a37a100e'
    app_secret = 'WrrTxjnANm2mt2s3CHFNJdIyowV1mHPF'
    # 获取tenant_access_token
    tenant_access_token = get_tenant_access_token(app_id, app_secret)
    url = 'https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=open_id'
    headers = {
        'Authorization': f'Bearer {tenant_access_token}',
        'Content-Type': 'application/json'
    }
    data = json.dumps(payload)
    response = requests.post(url, headers=headers, data=data)
    print(response.text)


@log_print
def init_open_id_dict():
    '''
    获取open_id字典
    :return: open_id字典
    :rtype: dict
    '''
    global open_id_dict
    with mysql_hook.get_cursor() as cur:
        cur.execute('SELECT name_en, open_id, description FROM sys_open_id_config')
        rs = cur.fetchall()
    for i in range(len(rs)):
        row = rs[i]
        open_id_dict[row[0]] = {'open_id': row[1], 'description': row[2]}
    logger.info(f'open_id_dict:{open_id_dict}')


@log_print
def init_group_conf():
    global feishu_group_conf
    with mysql_hook.get_cursor() as cur:
        cur.execute('SELECT group_type_name,group_name,access_token,secret FROM sys_alarm_group_config;')
        rs = cur.fetchall()
    feishu_group_conf = {}
    for i in range(len(rs)):
        row = rs[i]
        if row[0] == 'feishu':
            feishu_group_conf[row[1]] = {'access_token': row[2], 'secret': row[3]}
    logger.info(f'feishu_group_conf:{feishu_group_conf}')


@log_print
def render_feishu_elements_data_simple_style(alarm_conf: AlarmConf):
    # 北京时间 2007-12-03T10:15:30+08:00
    now = datetime.datetime.now(tz=datetime.timezone.utc)
    beijing_time = now.astimezone(datetime.timezone(datetime.timedelta(hours=8)))
    now_str = beijing_time.strftime('%Y-%m-%dT%H:%M:%S+08:00')
    # 去掉开头的换行符
    alarm_recipient = alarm_conf.alarm_recipients.split(',')[0]
    open_id = open_id_dict[alarm_recipient]['open_id']
    at_dict = {
        "tag": "div",
        "text": {
            "content": f"<at id={open_id}></at>",
            "tag": "lark_md",
        }
    }
    if alarm_conf.alarm_flag == 1:
        title = f"🚨【{alarm_conf.curr_env}】环境【{alarm_conf.data_type}】告警！！！"
        alarm_content = f'''告警内容:【{alarm_conf.data_type}】规则未全部通过
数据日期：{alarm_conf.data_date}'''
    else:
        title = f"✨【{alarm_conf.curr_env}】环境【{alarm_conf.data_type}】通知"
        alarm_content = f'''通知内容:【{alarm_conf.data_type}】规则全部通过
数据日期：{alarm_conf.data_date}'''
    # @{alarm_conf['alarm_recipients'].replace(',', ';@')}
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
                        "content": alarm_content
                    }
                }, {
                    "tag": "div",
                    "text": {
                        "content": f'发送时间：{now_str}',
                        "tag": "plain_text",
                        "lines": 1
                    }
                }
            ]
        }
    ]
    if alarm_conf.alarm_flag == 1:
        elements.append(at_dict)
    logger.debug(f'elements:{elements}')
    return elements, title


@log_print
def gen_sign(timestamp, secret):
    # 拼接timestamp和secret
    string_to_sign = '{}\n{}'.format(timestamp, secret)
    hmac_code = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()

    # 对结果进行base64处理
    sign = base64.b64encode(hmac_code).decode('utf-8')

    return sign


@log_print
def render_feishu_data(secret, elements_data, title, alarm_flag):
    timestamp = str(round(time.time()))
    sign = gen_sign(timestamp, secret)
    data = {
        "timestamp": timestamp,
        "sign": sign,
        "msg_type": "interactive",
        "card": {
            "elements": elements_data,
            "header": {
                "template": "turquoise" if alarm_flag == 0 else "red",
                "title": {
                    "content": title,
                    "tag": "plain_text"
                }
            }
        }
    }
    logger.info(f"feishu data {data}")
    return data


@log_print
def send_to_feishu(alarm_conf, feishu_group):
    alarm_recipients = alarm_conf.alarm_recipients.split(',')
    elements_data, title = render_feishu_elements_data_simple_style(alarm_conf)
    for recipient in alarm_recipients:
        open_id = open_id_dict[recipient.strip()]['open_id']
        logger.info(f'open_id:{open_id}')
        logger.info(f'elements_data:{elements_data}')
        # 发送到个人
        send_to_feishu_app(open_id, elements_data, title, alarm_conf.alarm_flag)
    secret = feishu_group_conf[feishu_group]['secret']
    access_token = feishu_group_conf[feishu_group]['access_token']
    feishu_data = render_feishu_data(secret, elements_data, title, alarm_conf.alarm_flag)
    # 发送到群组
    send_to_feishu_group(feishu_data, access_token)


@log_print
def send_to_feishu_group(feishu_data: dict, access_token: str):
    #     飞书机器人文档
    # https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot
    # https://open.feishu.cn/open-apis/bot/v2/hook/d1ce98ae-ad6a-4f80-8124-ae08dc4b7b9e
    url = f'https://open.feishu.cn/open-apis/bot/v2/hook/{access_token}'
    logger.info(url)
    headers = {'Content-Type': 'application/json'}
    r = requests.post(url, headers=headers, json=feishu_data).json()
    logger.info(r)
    # {'code': 19001, 'data': {}, 'msg': 'param invalid: incoming webhook access token invalid'}
    if r['StatusCode'] == 0:
        logger.info('飞书发送成功')
    else:
        logger.info(f"飞书发送失败{r['msg']}")


@log_print
def initialize():
    global mysql_hook
    mysql_hook = MySqlHook(mysql_conn_id='airflow_db')
    init_group_conf()
    init_open_id_dict()


@log_print
def alarm(alarm_conf,feishu_group):
    initialize()
    # 质检全部通过后，要通知的群
    logger.info(f'发送消息到feishu_group:{feishu_group},alarm_flag:{alarm_conf.alarm_flag}')
    send_to_feishu(alarm_conf, feishu_group)
    # # 读取告警配置
    # for style_conf in alarm_conf.style_conf_list:
    #     alarm_type_flag = 0 if style_conf['alarm_type'] == 'normal' else 1
    #     styles = style_conf['styles']
    #     # simple风格且告警类型一致
    #     if alarm_conf.alarm_flag == alarm_type_flag and 'simple' in styles:
    #         # 发送消息
    #         feishu_group = style_conf['group']
    #         logger.info(f'发送消息到feishu_group:{feishu_group},alarm_flag:{alarm_conf.alarm_flag}')
    #         send_to_feishu(alarm_conf, feishu_group)

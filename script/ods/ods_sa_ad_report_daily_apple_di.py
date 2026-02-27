from Crypto.PublicKey import ECC
from authlib.jose import jwt
import time

from google.ads.googleads.client import GoogleAdsClient
from google_auth_oauthlib.flow import Flow

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType, DoubleType
from urllib.parse import unquote
import datetime as dt
import hashlib
import json
import logging
import os
import re
import requests
import socket
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor, wait

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging_formatter = logging.Formatter(LOG_FORMAT)
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)

# APPLE认证相关配置
#APPLE_CLIENT_ID = "SEARCHADS.d2b97471-c24e-48be-9f2b-70b1261389fa"
#APPLE_TEAM_ID = "SEARCHADS.d2b97471-c24e-48be-9f2b-70b1261389fa"
#APPLE_KEY_ID = "5cc2423a-28ad-45d0-a1ba-d7ef215f4b9f"
#APPLE_CLIENT_SECRET = ''

APPLE_CLIENT_ID = "SEARCHADS.ff25a811-3d3d-40e4-84b3-6fdf30a5bded"
APPLE_TEAM_ID = "SEARCHADS.ff25a811-3d3d-40e4-84b3-6fdf30a5bded"
APPLE_KEY_ID = "d286ea5b-eda2-4421-b9eb-d39a7b090059"
APPLE_CLIENT_SECRET = ''

#clientId
#SEARCHADS.ff25a811-3d3d-40e4-84b3-6fdf30a5bded
#teamId
#SEARCHADS.ff25a811-3d3d-40e4-84b3-6fdf30a5bded
#keyId
#d286ea5b-eda2-4421-b9eb-d39a7b090059

# private-key.pem
#-----BEGIN EC PRIVATE KEY-----
#MHcCAQEEINk44zEeu5et9sKQQ6zxkZu7nHHAX9sovkc+1IbXW2bLoAoGCCqGSM49
#AwEHoUQDQgAEROvbb6s+yDZPeZaanJziA58xP+HbCnHVHM4nFdD/QRXHsADBuJ4N
#OWTODpNgXY/P2ay9DSkp0eDp54f9WR0epA==
#-----END EC PRIVATE KEY-----

# public-key.pem
#-----BEGIN PUBLIC KEY-----
#MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEROvbb6s+yDZPeZaanJziA58xP+Hb
#CnHVHM4nFdD/QRXHsADBuJ4NOWTODpNgXY/P2ay9DSkp0eDp54f9WR0epA==
#-----END PUBLIC KEY-----


# private-key.pem
# -----BEGIN PUBLIC KEY-----
# MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAENjUumyteJQhgVeLBR7o55SPnKQ/j
# 02Lw8NwrQ4L7O5aWf6YlATlB0oJz4gvrEB4gM6Y5fGEHzbfJSTxYZ00WGg==
# -----END PUBLIC KEY-----

# public-key.pem
# -----BEGIN PUBLIC KEY-----
# MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAENjUumyteJQhgVeLBR7o55SPnKQ/j
# 02Lw8NwrQ4L7O5aWf6YlATlB0oJz4gvrEB4gM6Y5fGEHzbfJSTxYZ00WGg==
# -----END PUBLIC KEY-----


exe_date = ''
# 定义表结构
# hive_table_schema = StructType([
#     StructField("report_date", StringType(), True),
#     StructField("media_platform", StringType(), True),
#     StructField("agent_name", StringType(), True),
#     StructField("account_id", StringType(), True),
#     StructField("account_name", StringType(), True),
#     StructField("campaign_id", StringType(), True),
#     StructField("campaign_name", StringType(), True),
#     StructField("ad_group_id", StringType(), True),
#     StructField("ad_group_name", StringType(), True),
#     StructField("ad_id", StringType(), True),
#     StructField("ad_name", StringType(), True),
#     StructField("ad_status", StringType(), True),
#     StructField("book_cost", DoubleType(), True),
#     StructField("currency", StringType(), True),
#     StructField("impression_cnt", LongType(), True),
#     StructField("click_cnt", LongType(), True),
#     StructField("landing_page_urls", StringType(), True),
#     StructField("ad_conversions_cnt", DoubleType(), True),
#     StructField("report_type", StringType(), True),
#     StructField("hive_load_time", StringType(), True),
#     StructField("country", StringType(), True),
#     StructField("ds", StringType(), True)
# ])


def log_print(func):
    def wrapper(*args, **kwargs):
        logger.info(f"{func.__name__} is starting...")
        result = func(*args, **kwargs)
        logger.info(f"{func.__name__} is finished")
        return result

    return wrapper



@log_print
def save_to_hive(report_data,ds):
    hive_table_schema = StructType([
        StructField("report_date", StringType(), True),
        StructField("media_platform", StringType(), True),
        StructField("agent_name", StringType(), True),
        StructField("account_id", StringType(), True),
        StructField("account_name", StringType(), True),
        StructField("campaign_id", StringType(), True),
        StructField("campaign_name", StringType(), True),
        StructField("ad_group_id", StringType(), True),
        StructField("ad_group_name", StringType(), True),
        StructField("ad_id", StringType(), True),
        StructField("ad_name", StringType(), True),
        StructField("ad_status", StringType(), True),
        StructField("book_cost", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("impression_cnt", LongType(), True),
        StructField("click_cnt", LongType(), True),
        StructField("landing_page_urls", StringType(), True),
        StructField("ad_conversions_cnt", DoubleType(), True),
        StructField("report_type", StringType(), True),
        StructField("hive_load_time", StringType(), True),
        StructField("country", StringType(), True),
        StructField("ds", StringType(), True)
    ])

    spark = SparkSession.builder.appName(
        f"ods_sa_ad_report_daily_apple_di_{exe_date}").enableHiveSupport().getOrCreate()
    # 创建 DataFrame
    # 将report_data的ds列内容设置为ds
    logger.info(f"hive_table_schema={hive_table_schema}")
    for d in report_data:
        # logger.info(f"--------{d}")
        # logger.info(f"{d.get('country')}")
        d['ds'] = ds
    df = spark.createDataFrame(report_data, schema=hive_table_schema)
    df.show(5)
    # 先删除分区数据
    hive_table_name = "sahm_ods.ods_sa_ad_report_daily_apple_di"
    # 将数据写入已有的Hive 表
    spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
    df.write.mode("overwrite").insertInto(hive_table_name)




@log_print
def generate_apple_client_secret():
    # 生成过一次即可
    audience = "https://appleid.apple.com"
    alg = "ES256"
    # 建议您将私钥与公钥文件置于 py 文件的同一目录下
    # private_key_file = r"./private-key.pem"
    # public_key_file = r"./public-key.pem"
    # # 如果私钥文件不存在，则创建私钥文件
    # if os.path.isfile(private_key_file):
    #     with open(private_key_file, "rt") as file:
    #         private_key = ECC.import_key(file.read())
    # else:
    #     private_key = ECC.generate(curve='P-256')
    #     with open(private_key_file, 'wt') as file:
    #         file.write(private_key.export_key(format='PEM'))
    #
    # # 如果公钥文件不存在，创建公钥文件
    # public_key = private_key.public_key()
    # if not os.path.isfile(public_key_file):
    #     with open(public_key_file, 'wt') as file:
    #         file.write(public_key.export_key(format='PEM'))

    # 获取当前时间戳
    issued_at_timestamp = int(dt.datetime.utcnow().timestamp())
    # 定义过期时间，不能超过 180 天，否则 Client Secert 会失效
    expiration_timestamp = issued_at_timestamp + 86400 * 180

    # 定义 JWT headers.
    headers = dict()
    headers['alg'] = alg
    headers['kid'] = APPLE_KEY_ID

    # 定义 JWT payload.
    payload = dict()
    payload['sub'] = APPLE_CLIENT_ID
    payload['aud'] = audience
    payload['iat'] = issued_at_timestamp
    payload['exp'] = expiration_timestamp
    payload['iss'] = APPLE_TEAM_ID

    # 获取私钥内容
    #private_key_content='''-----BEGIN EC PRIVATE KEY-----
#MHcCAQEEIKxliFLpsOdCqPYn/lZZJuR2vD3Gzs5wmU12YoDOodJIoAoGCCqGSM49
#AwEHoUQDQgAENjUumyteJQhgVeLBR7o55SPnKQ/j02Lw8NwrQ4L7O5aWf6YlATlB
#0oJz4gvrEB4gM6Y5fGEHzbfJSTxYZ00WGg==
#-----END EC PRIVATE KEY-----'''
    private_key_content = '''-----BEGIN EC PRIVATE KEY-----
MHcCAQEEINk44zEeu5et9sKQQ6zxkZu7nHHAX9sovkc+1IbXW2bLoAoGCCqGSM49
AwEHoUQDQgAEROvbb6s+yDZPeZaanJziA58xP+HbCnHVHM4nFdD/QRXHsADBuJ4N
OWTODpNgXY/P2ay9DSkp0eDp54f9WR0epA==
-----END EC PRIVATE KEY-----'''
    private_key = ECC.import_key(private_key_content)
    # with open(private_key_file, 'rt') as file:
    #     private_key = ECC.import_key(file.read())

    # 编码 JWT 并用私钥做签名
    client_secret = jwt.encode(
        header=headers,
        payload=payload,
        key=private_key.export_key(format='PEM')
    ).decode('UTF-8')
    # 将 Client secret 写入文件中
    # with open('../client_secret.txt', 'w') as output:
    #     output.write(client_secret)
    # 打印output
    # logger.info(f'client_secret:{client_secret}')
    global APPLE_CLIENT_SECRET
    APPLE_CLIENT_SECRET=client_secret
    return client_secret


@log_print
def get_apple_token(client_secret):
    headers = {
        'Host': 'appleid.apple.com',
        'Content-Type': 'application/x-www-form-urlencoded',
    }
    data = {
        'grant_type': 'client_credentials',
        'client_id': APPLE_CLIENT_ID,
        'client_secret': client_secret,
        'scope': 'searchadsorg',
    }
    response = requests.post('https://appleid.apple.com/auth/oauth2/token', headers=headers, data=data).json()
    # logger.info(f'token response: {response}')
    access_token = response['access_token']
    return access_token


@log_print
def request_apple_report(url, token, report_date, org_id, offset=0, page_size=1000, order_by_filed='adId', group_by_fields=None):
    # 默认不使用分组
    use_group_by = group_by_fields is not None and len(group_by_fields) > 0

    # 根据是否使用分组设置参数
    if use_group_by:
        return_row_totals = False
        return_grand_totals = False
    else:
        return_row_totals = True
        return_grand_totals = True

    org_id = org_id

    payload_data = {
        "startTime": report_date,
        "endTime": report_date,
        "granularity": "DAILY",
        "selector": {
            "orderBy": [
                {
                    "field": order_by_filed,
                    "sortOrder": "ASCENDING"
                }
            ],
            "conditions": [],
            "pagination": {
                "offset": offset,
                "limit": page_size
            }
        },
        "timeZone": "UTC",
        "returnRecordsWithNoMetrics": False,
        "returnRowTotals": return_row_totals,
        "returnGrandTotals": return_grand_totals
    }

    # 只有在指定了分组字段时才添加 groupBy
    if use_group_by:
        payload_data["groupBy"] = group_by_fields

    payload = json.dumps(payload_data)

    headers = {
        'Authorization': f'Bearer {token}',
        'X-AP-Context': f'orgId={org_id}',
        'Content-Type': 'application/json',
        # 'Cookie': 'JSESSIONID=9FB84EA4E74384EF7F85592B3C41F293'
    }
    try:
        response = requests.request("POST", url, headers=headers, data=payload)
    except Exception as e:
        logger.info(f'request apple report error response:{response.text}')
        logger.info(f'request apple report error:{e}')
    # logger.debug(f'report response:{response}')
    return response.json()


@log_print
def get_apple_ad_report_by_campaign(campaign_id, access_token, report_date, org_id):
    offset = 0
    page_size = 1000
    # 获取总数
    url = f"https://api.searchads.apple.com/api/v5/reports/campaigns/{campaign_id}/ads"
    total_cnt = request_apple_report(url, access_token, report_date, org_id)['pagination']['totalResults']
    # logger.info("total_cnt:"+str(total_cnt))
    report_rows = []
    #     分页查询
    while offset < total_cnt:
        logger.info(f'offset:{offset}')
        # 追加数据
        report_rows.extend(
            request_apple_report(url, access_token, report_date, org_id, offset, page_size)['data'][
                'reportingDataResponse'][
                'row'])
        offset += page_size
    logger.info(f'apple report_date:{report_date} campaign_id:{campaign_id} len(report_rows):{len(report_rows)}')
    return report_rows


@log_print
def get_apple_group_report_by_campaign(campaign_id, access_token, report_date, org_id):
    offset = 0
    page_size = 1000
    # 获取总数
    url = f"https://api.searchads.apple.com/api/v5/reports/campaigns/{campaign_id}/adgroups"

    # 指定按国家/地区分组
    group_by = ["countryOrRegion"]

    # 不按国家分组
    # total_cnt = request_apple_report(url, access_token, report_date, org_id, order_by_filed='defaultBidAmount')['pagination']['totalResults']

    # 按照国家分组
    total_cnt = request_apple_report(url, access_token, report_date, org_id, order_by_filed='defaultBidAmount', group_by_fields=group_by)['pagination']['totalResults']
    report_rows = []
    #     分页查询
    while offset < total_cnt:
        logger.info(f'offset:{offset}')
        # 追加数据
        # 不按国家分组
        # report_rows.extend(request_apple_report(url, access_token, report_date, org_id, offset, page_size,order_by_filed='defaultBidAmount')['data']['reportingDataResponse']['row'])

        # 按照国家分组
        report_rows.extend(request_apple_report(url, access_token, report_date, org_id, offset, page_size,order_by_filed='defaultBidAmount', group_by_fields=group_by)['data']['reportingDataResponse']['row'])
        offset += page_size
    logger.info(f'apple report_date:{report_date} campaign_id:{campaign_id} len(report_rows):{len(report_rows)}')
    return report_rows


@log_print
def get_apple_total_cnt(url, access_token, org_id):
    """
    获取广告系列、广告组、广告数量
    """
    payload = {
        "offset": 0,
        "limit": 10
    }
    headers = {
        'Authorization': f'Bearer {access_token}',
        'X-AP-Context': f'orgId={org_id}',
        'Content-Type': 'application/json',
    }
    logger.info(f'url:{url}')
    try:
        response = requests.get(url, headers=headers, params=payload)
        # 获取总数
        total_cnt = response.json()['pagination']['totalResults']
    except Exception as e:
        logger.info(f'get_apple_total_cnt error:{e}')
        logger.info(f'get_apple_total_cnt error response.text:{response.text}')
    return total_cnt


@log_print
def get_apple_all_id_name(url, access_token, org_id):
    total_cnt = get_apple_total_cnt(url, access_token, org_id)
    offset = 0
    page_size = 500
    id_name_dict = {}
    while offset < total_cnt:
        payload = {
            "offset": offset,
            "limit": page_size
        }
        headers = {
            'Authorization': f'Bearer {access_token}',
            'X-AP-Context': f'orgId={org_id}',
            'Content-Type': 'application/json',
        }
        response = requests.get(url, headers=headers, params=payload).json()
        id_name_dict_tmp = {}
        for d in response['data']:
            id_name_dict_tmp[d['id']] = d['name']
        # 更新id_name_dict
        id_name_dict.update(id_name_dict_tmp)
        # offset更新
        offset += page_size
    logger.info(f'url:{url} len(id_name_dict):{len(id_name_dict)}')
    return id_name_dict


@log_print
def get_apple_all_campaign_dict(access_token, org_id):
    url = "https://api.searchads.apple.com/api/v5/campaigns"
    campaigns_dict = get_apple_all_id_name(url, access_token, org_id)
    logger.info(f'len(campaigns_dict):{len(campaigns_dict)}')
    return campaigns_dict


@log_print
def get_apple_all_group_dict(campaigns_dict, access_token, org_id):
    groups_dict = {}
    for campaign_id in campaigns_dict.keys():
        logger.info("campaign_id:"+str(campaign_id))
        url = f"https://api.searchads.apple.com/api/v5/campaigns/{campaign_id}/adgroups"
        groups_dict_tmp = get_apple_all_id_name(url, access_token, org_id)
        logger.info(
            f'campaign_id:{campaign_id} campaign_name:{campaigns_dict[campaign_id]} len(groups_dict_tmp):{len(groups_dict_tmp)}')
        # key拼上campaign_id
        groups_dict_tmp = {f'{campaign_id}_{k}': v for k, v in groups_dict_tmp.items()}
        groups_dict.update(groups_dict_tmp)
    logger.info(f'len(groups_dict):{len(groups_dict)}')
    return groups_dict


@log_print
def get_apple_all_ad_dict(campaigns_dict, groups_dict, access_token, org_id):
    ads_dict = {}
    for group_id_concat in groups_dict.keys():
        campaign_id, group_id = group_id_concat.split('_')
        campaign_id, group_id = int(campaign_id), int(group_id)
        url = f"https://api.searchads.apple.com/api/v5/campaigns/{campaign_id}/adgroups/{group_id}/ads"
        ads_dict_tmp = get_apple_all_id_name(url, access_token, org_id)
        logger.info(
            f'campaign_id:{campaign_id} campaign_name:{campaigns_dict[campaign_id]} group_id_concat:{group_id_concat},group_id:{group_id} group_name:{groups_dict[group_id_concat]}  len(ads_dict_tmp):{len(ads_dict_tmp)}')

        # key拼上campaign_id and  group_id
        ads_dict_tmp = {f'{campaign_id}_{group_id}_{k}': v for k, v in ads_dict_tmp.items()}
        ads_dict.update(ads_dict_tmp)
    logger.info(f'len(ads_dict):{len(ads_dict)}')
    return ads_dict


@log_print
def get_apple_miss_ad_report(report_date, campaigns_dict, groups_dict, have_ad_groups, access_token, org_id):
    # 有广告组但没广告
    miss_groups = set(groups_dict.keys()) - have_ad_groups
    logger.info(f'report_date:{report_date} len(miss_groups):{len(miss_groups)} miss_groups:{miss_groups}')
    miss_campaigns = {int(k.split('_')[0]) for k in miss_groups}
    miss_row_dict_list = []
    for campaign_id in miss_campaigns:
        res_data = get_apple_group_report_by_campaign(campaign_id, access_token, report_date, org_id)
        logger.info(f"report_date:{report_date} 无广告的campaign_id:{campaign_id} {campaigns_dict[campaign_id]}")
        for row in res_data:
            if f"{campaign_id}_{row['metadata']['adGroupId']}" in miss_groups:
                row_detail = row['total']
                metadata = row['metadata']
                campaign_id = metadata['campaignId']
                ad_group_id = metadata['adGroupId']
                logger.info(
                    f"无广告的campaign_id及ad_group_id:campaign_id:{campaign_id} {campaigns_dict[campaign_id]} ad_group_id:{ad_group_id} {groups_dict[f'{campaign_id}_{ad_group_id}']}")
                row_dict = {
                    'report_date': report_date
                    , 'media_platform': 'Apple Search Ads'
                    , 'agent_name': 'FBMagic'
                    , 'account_id': org_id
                    , 'account_name': ''
                    , 'campaign_id': campaign_id
                    , 'campaign_name': campaigns_dict[campaign_id]
                    , 'ad_group_id': ad_group_id
                    , 'ad_group_name': groups_dict[f'{campaign_id}_{ad_group_id}']
                    , 'ad_id': '-1'
                    , 'ad_name': ''
                    , 'ad_status': ''
                    , 'book_cost': float(row_detail['localSpend']['amount'])
                    , 'currency': row_detail['localSpend']['currency']
                    , 'impression_cnt': row_detail['impressions']
                    , 'click_cnt': row_detail['taps']
                    , 'landing_page_urls': ''
                    , 'ad_conversions_cnt': float(row_detail['tapInstalls'])
                    , 'report_type': 'ad_group'
                    , 'hive_load_time': dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    , 'ds': exe_date
                }
                miss_row_dict_list.append(row_dict)
    logger.info(f'len(miss_row_dict_list):{len(miss_row_dict_list)}')
    return miss_row_dict_list


@log_print
def fetch_apple_report(report_date, campaigns_dict, groups_dict, apple_access_token, org_id):
    # client_secret = generate_client_secret()
    # ads_dict = get_apple_all_ad_dict(campaigns_dict, groups_dict, access_token)
    report_rows_total = []
    for campaign_id in campaigns_dict.keys():
        report_rows_campaign = get_apple_ad_report_by_campaign(campaign_id, apple_access_token, report_date, org_id)
        logger.info(
            f'campaign_id:{campaign_id} campaign_name:{campaigns_dict[campaign_id]} len(report_rows_campaign):{len(report_rows_campaign)}')
        report_rows_total.extend(report_rows_campaign)
    logger.info(f'apple report_date:{report_date} len(report_rows_total):{len(report_rows_total)}')
    ad_row_dict_list = []
    have_ad_groups = set()
    for row in report_rows_total:
        row_detail = row['total']
        metadata = row['metadata']
        campaign_id = metadata['campaignId']
        ad_group_id = metadata['adGroupId']
        ad_id = metadata['adId']
        row_dict = {
            'report_date': report_date
            , 'media_platform': 'Apple Search Ads'
            , 'agent_name': 'FBMagic'
            , 'account_id': org_id
            , 'account_name': ''
            , 'campaign_id': campaign_id
            , 'campaign_name': campaigns_dict[campaign_id]
            , 'ad_group_id': ad_group_id
            , 'ad_group_name': groups_dict[f'{campaign_id}_{ad_group_id}']
            , 'ad_id': ad_id
            , 'ad_name': metadata['adName']
            , 'ad_status': metadata['adDisplayStatus']
            , 'book_cost': float(row_detail['localSpend']['amount'])
            , 'currency': row_detail['localSpend']['currency']
            , 'impression_cnt': row_detail['impressions']
            , 'click_cnt': row_detail['taps']
            , 'landing_page_urls': ''
            , 'ad_conversions_cnt': float(row_detail['tapInstalls'])
            , 'report_type': 'ad'
            , 'hive_load_time': dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            , 'ds': exe_date
        }
        have_ad_groups.add(f'{campaign_id}_{ad_group_id}')
        ad_row_dict_list.append(row_dict)
    logger.debug(f'apple row_dict_list:{ad_row_dict_list}')
    logger.info(f'apple len(row_dict_list):{len(ad_row_dict_list)}')
    miss_row_dict_list = get_apple_miss_ad_report(report_date, campaigns_dict, groups_dict, have_ad_groups,
                                                  apple_access_token, org_id)
    row_dict_list = ad_row_dict_list + miss_row_dict_list
    return row_dict_list

@log_print
def fetch_apple_group_report(report_date, campaigns_dict, groups_dict, access_token,org_id):
    report_rows_total = []
    for campaign_id in campaigns_dict.keys():
        res_data = get_apple_group_report_by_campaign(campaign_id, access_token, report_date, org_id)
        logger.info(f"report_date:{report_date} campaign_id:{campaign_id} {campaigns_dict[campaign_id]}")
        for row in res_data:
            row_detail = row['total']
            metadata = row['metadata']
            campaign_id = metadata['campaignId']
            ad_group_id = metadata['adGroupId']
            logger.info(
                f"campaign_id及ad_group_id:campaign_id:{campaign_id} {campaigns_dict[campaign_id]} ad_group_id:{ad_group_id} {groups_dict[f'{campaign_id}_{ad_group_id}']}")
            row_dict = {
                'report_date': report_date
                , 'media_platform': 'Apple Search Ads'
                , 'agent_name': 'FBMagic'
                , 'account_id': org_id
                , 'account_name': ''
                , 'campaign_id': campaign_id
                , 'campaign_name': campaigns_dict[campaign_id]
                , 'ad_group_id': ad_group_id
                , 'ad_group_name': groups_dict[f'{campaign_id}_{ad_group_id}']
                , 'ad_id': '-1'
                , 'ad_name': ''
                , 'ad_status': ''
                , 'book_cost': float(row_detail['localSpend']['amount'])
                , 'currency': row_detail['localSpend']['currency']
                , 'impression_cnt': row_detail['impressions']
                , 'click_cnt': row_detail['taps']
                , 'landing_page_urls': ''
                , 'ad_conversions_cnt': float(row_detail['tapInstalls'])
                , 'report_type': 'ad_group'
                , 'hive_load_time': dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                , 'ds': exe_date
            }
            report_rows_total.append(row_dict)
    logger.info(f'len(report_rows_total):{len(report_rows_total)}')
    return report_rows_total

@log_print
def fetch_apple_group_report_with_country(report_date, campaigns_dict, groups_dict, access_token,org_id):
    report_rows_total = []
    for campaign_id in campaigns_dict.keys():
        # if campaign_id == "1749925346":
        #     continue
        res_data = get_apple_group_report_by_campaign(campaign_id, access_token, report_date, org_id)
        logger.info(f"report_date:{report_date} campaign_id:{campaign_id} {campaigns_dict[campaign_id]}")
        for row in res_data:
            row_details = row['granularity']
            book_cost = 0
            currency = ''
            impression_cnt = 0
            click_cnt = 0
            ad_conversions_cnt = 0
            for row_detail in row_details:
                book_cost += float(row_detail['localSpend']['amount'])
                currency = row_detail['localSpend']['currency']
                impression_cnt += row_detail['impressions']
                click_cnt += row_detail['taps']
                ad_conversions_cnt += float(row_detail['tapInstalls'])
            metadata = row['metadata']
            campaign_id = metadata['campaignId']
            ad_group_id = metadata['adGroupId']
            country = metadata['countryOrRegion'] if metadata['countryOrRegion'] and metadata['countryOrRegion'].lower() != "none" else 'unknown'
            # logger.info(f"=========={country}")
            logger.info(
                f"campaign_id及ad_group_id:campaign_id:{campaign_id} {campaigns_dict[campaign_id]} ad_group_id:{ad_group_id} {groups_dict[f'{campaign_id}_{ad_group_id}']}")
            row_dict = {
                'report_date': report_date
                , 'media_platform': 'Apple Search Ads'
                , 'agent_name': 'FBMagic'
                , 'account_id': org_id
                , 'account_name': ''
                , 'campaign_id': campaign_id
                , 'campaign_name': campaigns_dict[campaign_id]
                , 'ad_group_id': ad_group_id
                , 'ad_group_name': groups_dict[f'{campaign_id}_{ad_group_id}']
                , 'ad_id': '-1'
                , 'ad_name': ''
                , 'ad_status': ''
                , 'book_cost': book_cost
                , 'currency': currency
                , 'impression_cnt': impression_cnt
                , 'click_cnt': click_cnt
                , 'landing_page_urls': ''
                , 'ad_conversions_cnt': ad_conversions_cnt
                , 'report_type': 'ad_group'
                , 'hive_load_time': dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                , 'country': country
                , 'ds': exe_date
            }
            report_rows_total.append(row_dict)
            # logger.info(row_dict)
    logger.info(f'len(report_rows_total):{len(report_rows_total)}')
    return report_rows_total

@log_print
def fetch_report(report_date):
    org_ids = ['8777210', '8578210', '8334820', '19154094', '19155298']
    # org_ids = ['8334820']
    if report_date >= '2024-06-01':
        apple_report = []
        for org_id in org_ids:
            apple_access_token = get_apple_token(APPLE_CLIENT_SECRET)
            # logger.info("apple_access_token:"+apple_access_token)
            # 获取所有广告系列
            apple_campaigns_dict = get_apple_all_campaign_dict(apple_access_token, org_id)
            # logger.info("org_id:"+str(org_id))
            # logger.info("apple_campaigns_dict:"+str(apple_campaigns_dict))
            apple_groups_dict = get_apple_all_group_dict(apple_campaigns_dict, apple_access_token, org_id)
            # logger.info("apple_groups_dict:" + str(apple_groups_dict))
            # apple_report_tmp = fetch_apple_report(report_date, apple_campaigns_dict, apple_groups_dict,apple_access_token,org_id)
            # 修改为直接获取广告组数据
            # apple_report_tmp = fetch_apple_group_report(report_date, apple_campaigns_dict, apple_groups_dict,apple_access_token,org_id)
            apple_report_tmp = fetch_apple_group_report_with_country(report_date, apple_campaigns_dict, apple_groups_dict,apple_access_token,org_id)
            apple_report.extend(apple_report_tmp)
    else:
        apple_report = []
    # report_data = google_report + apple_report
    report_data =  apple_report
    logger.debug(f'report_date:{report_date} report_data:{report_data}')
    return report_data


@log_print
def concurrent_fetch_report(near_date_cnt, max_workers):
    report_data = []
    pool = ThreadPoolExecutor(max_workers)
    # 等待所有线程执行完
    features = []
    for i in range(1 - near_date_cnt, 1):
        # 多线程执行
        report_date = (dt.datetime.strptime(exe_date, '%Y-%m-%d') + dt.timedelta(days=i)).strftime('%Y-%m-%d')
        logger.info(f'report_date:{report_date}')
        features.append(pool.submit(fetch_report, report_date))
        # 获取结果
    wait(features)
    for future in features:
        report_data += future.result()
    pool.shutdown(wait=True)
    return report_data


@log_print
def serial_fetch_report(near_date_cnt):
    report_data = []
    max_retries = 20  # 最大重试次数
    for i in range(1 - near_date_cnt, 1):
        report_date = (dt.datetime.strptime(exe_date, '%Y-%m-%d') + dt.timedelta(days=i)).strftime('%Y-%m-%d')
        logger.info(f"Starting to fetch data for {report_date}")

        # 对单个日期进行最多重试次数
        for retry in range(max_retries):
            try:
                data = fetch_report(report_date)
                report_data.extend(data)
                break  # 成功后跳出重试循环
            except Exception as e:
                # 记录每次失败的详细信息
                error_msg = f"Error fetching {report_date} (retry {retry + 1}/{max_retries}): {str(e)}"
                logger.error(error_msg)
                if retry < max_retries - 1:
                    logger.info(f"Retrying in 1 minute...")
                    time.sleep(60)  # 等待1分钟再重试

    logger.info(f"serial_fetch_report completed. Total data rows: {len(report_data)}")
    return report_data


def main():
    global exe_date
    if sys.platform == 'win32':
        exe_date = '2025-01-01'
        sync_type = 'inc'
        near_date_cnt = 1
        start_report_date='2025-01-01'
    else:
        exe_date = sys.argv[1]
        sync_type = sys.argv[2]
        if len(sys.argv) > 3:
            start_report_date = sys.argv[3]
        else:
            start_report_date = ''
        # exe_date是1号拉35天数据，否则拉7天数据
        if sync_type == 'inc':
            if start_report_date == '':
                date_day = int(exe_date.split('-')[2])
                if date_day == 1:
                    near_date_cnt = 35
                else:
                    near_date_cnt = 7
            else:
                near_date_cnt = (dt.datetime.strptime(exe_date, '%Y-%m-%d') - dt.datetime.strptime(start_report_date,
                                                                                                   '%Y-%m-%d')).days + 1
        # 如果有第三个参数，则使用第三个参数作为开始拉取日期，并计算出near_date_cnt
        else:
            if start_report_date == '':
                start_report_date = '2024-10-01'
            # 校验start_report_date格式
            try:
                dt.datetime.strptime(start_report_date, '%Y-%m-%d')
            except ValueError:
                raise ValueError("Invalid date format. Expected YYYY-MM-DD.")
            near_date_cnt = (dt.datetime.strptime(exe_date, '%Y-%m-%d') - dt.datetime.strptime(start_report_date,
                                                                                               '%Y-%m-%d')).days + 1
    logger.info(
        f'exe_date:{exe_date} sync_type:{sync_type} near_date_cnt:{near_date_cnt} start_report_date:{start_report_date}  len(sys.argv):{len(sys.argv)} sys.argv:{sys.argv}')
    # report_data = concurrent_fetch_report(near_date_cnt, max_workers)
    generate_apple_client_secret()
    # logger.info("APPLE_CLIENT_SECRET:"+APPLE_CLIENT_SECRET)
    report_data = serial_fetch_report(near_date_cnt)
    # logger.info(f'exe_date:{exe_date} report_data:{report_data}')
    # for i in range(10):
    #     logger.info(f'{report_data[i]}')
    ds = '1970-01-01' if sync_type == 'init' else exe_date
    logger.info(f'ds:{ds} len(report_data):{len(report_data)}')
    save_to_hive(report_data,ds)


if __name__ == '__main__':
    main()

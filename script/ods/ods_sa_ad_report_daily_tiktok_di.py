from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType, DoubleType
import requests
import logging
from datetime import datetime, timedelta
import time
import json
import sys

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging_formatter = logging.Formatter(LOG_FORMAT)
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)

# TIKTOK_APP_ID = "7532366193278222337"
# TIKTOK_APP_SECRET = "b4b3f1ac3dc0e2128ddc65e82b35031b5dc87955"
# TIKTOK_ACCESS_TOKEN = "3322930b9955d4ce333aafee29023a5a000d8845"

# 应用ID：7532719745502707713
# 秘钥：66086e12ae5a340f807db238e8856c068882b265
# 广告主授权URL：https://business-api.tiktok.com/portal/auth?app_id=7532719745502707713&state=your_custom_params&redirect_uri=https%3A%2F%2Fwww.thinkingdata.cn%2F
# https://www.thinkingdata.cn/?auth_code=0bfcffb6550712c847ab0b308d62895dc8d1980c&code=0bfcffb6550712c847ab0b308d62895dc8d1980c&state=your_custom_params
TIKTOK_APP_ID = "7532719745502707713"
TIKTOK_APP_SECRET = "66086e12ae5a340f807db238e8856c068882b265"
TIKTOK_ACCESS_TOKEN = "6256cd4e68559b997add6239ed716a6f1124ce0d"

exe_date = ''

# 全局变量，用于存储所有广告组key,value
all_adviser_ad_groups = {}

def log_print(func):
    def wrapper(*args, **kwargs):
        logger.info(f"{func.__name__} is starting...")
        result = func(*args, **kwargs)
        logger.info(f"{func.__name__} is finished")
        return result

    return wrapper

@log_print
def save_to_hive(report_data,ds):
    # 定义表结构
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

    spark = SparkSession.builder.appName(f"ods_sa_ad_report_daily_tiktok_di_{exe_date}").enableHiveSupport().getOrCreate()
    # 创建 DataFrame
    # 将report_data的ds列内容设置为ds
    for d in report_data:
        d['ds'] = ds
    df = spark.createDataFrame(report_data, schema=hive_table_schema)
    df.show()
    hive_table_name = "sahm_ods.ods_sa_ad_report_daily_tiktok_di"
    # 将数据写入已有的Hive 表
    spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
    df.write.mode("overwrite").insertInto(hive_table_name)

@log_print
def get_access_token(app_id, app_secret, auth_code):
    """
    通过授权码获取 Access Token
    """
    url = "https://business-api.tiktok.com/open_api/v1.3/oauth2/access_token/"

    headers = {
        "Content-Type": "application/json"
    }

    payload = {
        "app_id": app_id,
        "secret": app_secret,
        "auth_code": auth_code
    }

    response = requests.post(url, headers=headers, json=payload)
    return response.json()

@log_print
def get_advertiser_list():
    url = "https://business-api.tiktok.com/open_api/v1.3/oauth2/advertiser/get/"

    headers = {
        "Access-Token": TIKTOK_ACCESS_TOKEN,
        "Content-Type": "application/json"
    }

    params = {
        "app_id":TIKTOK_APP_ID,
        "secret":TIKTOK_APP_SECRET
    }

    response = requests.get(url, headers=headers, params=params)

    result = response.json()
    if result.get("code") != 0:
        logger.info(f"获取广告账号列表失败: {result.get('message')}")
        return []
    else:
        data = result.get("data", {})
        advertisers = data.get("list", [])
        logger.info(f"获取广告账号列表成功，共 {len(advertisers)} 个广告账号:")
        # for advertiser in advertisers:
        #     logger.info(f"- 广告账号ID: {advertiser.get('advertiser_id')}, 名称: {advertiser.get('advertiser_name')}")
        return advertisers


@log_print
def get_ad_groups(advertiser_id, page=1, page_size=100):
    """
    获取广告主下的广告组列表

    Args:
        advertiser_id (str): 广告主 ID
        page (int): 页码，默认为1
        page_size (int): 每页数量，默认为100

    Returns:
        dict: 包含广告组列表和分页信息的响应数据
    """
    url = "https://business-api.tiktok.com/open_api/v1.3/adgroup/get/"

    headers = {
        "Access-Token": TIKTOK_ACCESS_TOKEN,
        "Content-Type": "application/json"
    }

    params = {
        "advertiser_id": advertiser_id,
        "page": page,
        "page_size": page_size
    }

    response = requests.get(url, headers=headers, params=params)
    return response.json()


@log_print
def get_all_ad_groups(advertiser_id):
    """
    获取广告主下的所有广告组（处理分页）

    Args:
        advertiser_id (str): 广告主 ID

    Returns:
        list: 所有广告组列表
    """
    all_ad_groups = []
    page = 1
    page_size = 100  # 每页最大数量

    while True:
        time.sleep(3)  # 添加延迟避免请求过于频繁
        result = get_ad_groups(advertiser_id, page, page_size)

        # 检查响应是否成功
        if result.get("code") != 0:
            logger.error(f"获取广告主 {advertiser_id} 的广告组列表失败: {result.get('message')}")
            break

        data = result.get("data", {})
        ad_groups = data.get("list", [])
        page_info = data.get("page_info", {})
        total_number = page_info.get("total_number", 0)
        page = page_info.get("page", 0)
        total_page = page_info.get("total_page", 0)

        # 添加当前页的广告组到总列表中
        # 打印前几条数据作为示例
        if ad_groups:
            logger.info(f"已获取广告主 {advertiser_id} 的广告组列表，第 {page} 页，共 {total_page} 页，当前页 {len(ad_groups)} 条，总计 {total_number} 条")

            # for ad_group in ad_groups[:100]:  # 只显示前5个
            for ad_group in ad_groups:
                ad_group_dict = {
                    "advertiser_id" : ad_group.get("advertiser_id", "")
                    ,"campaign_id" : ad_group.get("campaign_id", "")
                    ,"campaign_name" : ad_group.get("campaign_name", "")
                    ,"adgroup_id" : ad_group.get("adgroup_id", "")
                    ,"adgroup_name" : ad_group.get("adgroup_name", "")
                    ,"operation_status" : ad_group.get("operation_status", "")
                    ,"secondary_status" : ad_group.get("secondary_status", "")
                    ,"is_smart_performance_campaign" : ad_group.get("is_smart_performance_campaign", "False")
                    ,"app_download_url" : ad_group.get("app_download_url", "")
                }

                all_ad_groups.append(ad_group_dict)
                # logger.info(f"  - 广告组ID: {ad_group_dict['adgroup_id']}, 广告组名称: {ad_group_dict['adgroup_name']}, 所属广告系列: {ad_group_dict['campaign_id']}-{ad_group_dict['campaign_name']}, 广告组操作状态: {ad_group_dict['operation_status']}, 广告组二级状态: {ad_group_dict['secondary_status']}, 是否为自动化类型的推广系列中的广告组: {ad_group_dict['is_smart_performance_campaign']}, App下载链接: {ad_group_dict['app_download_url']}")
        else:
            logger.info(f"广告主ID: {advertiser_id}) 下没有广告组")
        # all_ad_groups.extend(ad_groups)

        # 如果已获取到最后一页，则退出循环
        if page >= total_page:
            break

        page += 1

    return all_ad_groups


@log_print
def get_all_advertisers_ad_groups(advertisers):
    """
    获取多个广告主下的所有广告组

    Args:
        advertisers (list): 广告主列表

    Returns:
        dict: 每个广告主对应的广告组列表
    """
    all_ad_groups = {}

    for advertiser in advertisers:
        advertiser_id = advertiser.get("advertiser_id")
        advertiser_name = advertiser.get("advertiser_name", "")

        logger.info(f"开始获取广告主 {advertiser_name} (ID: {advertiser_id}) 的广告组列表...")

        time.sleep(3)  # 在处理不同广告主之间添加较长的延迟
        try:
            ad_groups = get_all_ad_groups(advertiser_id)
            all_ad_groups[advertiser_id] = ad_groups

            if ad_groups:
                logger.info(f"广告主 {advertiser_name} (ID: {advertiser_id}) 的广告组列表获取成功，共 {len(ad_groups)} 个广告组")
            else:
                logger.info(f"广告主 {advertiser_name} (ID: {advertiser_id}) 下没有广告组")

        except Exception as e:
            logger.error(f"获取广告主 {advertiser_id} 的广告组列表时出错: {e}")

    return all_ad_groups


@log_print
def get_adgroup_report(advertiser_id, adgroup_ids=None, start_date=None, end_date=None):
    """
    获取广告主下的广告组报表数据（支持分页查询）

    Args:
        advertiser_id (str): 广告主 ID
        adgroup_ids (list): 广告组 ID 列表，如不提供则查询所有广告组
        start_date (str): 开始日期，格式为 YYYY-MM-DD，如不提供则默认为7天前
        end_date (str): 结束日期，格式为 YYYY-MM-DD，如不提供则默认为昨天

    Returns:
        list: 广告组报表数据列表
    """
    # 设置默认日期范围（最近7天）
    if not start_date:
        start_date = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")
    if not end_date:
        end_date = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")

    url = "https://business-api.tiktok.com/open_api/v1.3/report/integrated/get/"

    headers = {
        "Access-Token": TIKTOK_ACCESS_TOKEN,
        "Content-Type": "application/json"
    }

    # 如果提供了广告组ID列表，则分批查询
    if adgroup_ids and len(adgroup_ids) > 0:
        all_reports = []

        # 每批最多10个广告组ID
        batch_size = 100
        for i in range(0, len(adgroup_ids), batch_size):
            time.sleep(3)  # 避免请求过于频繁
            batch_adgroup_ids = adgroup_ids[i:i + batch_size]

            # 构造filtering参数
            filtering_json = [{
                "field_name": "adgroup_ids",
                "filter_type": "IN",
                "filter_value": json.dumps(batch_adgroup_ids)
            }]

            # 分页查询
            page = 1
            has_more = True

            while has_more:
                # 请求参数
                params = {
                    "advertiser_id": advertiser_id,
                    "service_type": "AUCTION",  # 竞价广告
                    "report_type": "BASIC",  # 基础报表
                    "data_level": "AUCTION_ADGROUP",  # 广告组级别数据
                    "dimensions": '["adgroup_id","stat_time_day","country_code"]',  # 维度
                    "metrics": '["advertiser_id","advertiser_name","campaign_id","campaign_name","adgroup_name","adgroup_download_url","currency","spend","impressions","engagements","conversion"]',
                    # 指标
                    "filtering": json.dumps(filtering_json),
                    "start_date": start_date,
                    "end_date": end_date,
                    "page": page,
                    "page_size": 1000  # 最大页面大小
                }

                time.sleep(3)  # 避免请求过于频繁

                response = requests.get(url, headers=headers, params=params)
                result = response.json()

                if result.get("code") != 0:
                    logger.info(f"获取广告主 {advertiser_id} 的广告组报表失败: {result.get('message')}")
                    # 不要直接返回，继续处理其他批次
                    break
                else:
                    data = result.get("data", {})
                    report_data = data.get("list", [])
                    all_reports.extend(report_data)

                    # 检查分页信息
                    page_info = data.get("page_info", {})
                    current_page = page_info.get("page", page)
                    total_page = page_info.get("total_page", 1)

                    logger.info(f"获取广告主 {advertiser_id} 的广告组报表成功，批次 {i // batch_size + 1}，第 {current_page} 页，共 {total_page} 页，本页 {len(report_data)} 条数据")

                    # 判断是否还有更多页面
                    if current_page >= total_page:
                        has_more = False
                    else:
                        page += 1

        logger.info(f"获取广告主 {advertiser_id} 的广告组报表完成，总共 {len(all_reports)} 条数据")
        return all_reports
    else:
        # 不使用过滤条件，查询所有广告组（也支持分页）
        all_reports = []
        page = 1
        has_more = True

        while has_more:
            params = {
                "advertiser_id": advertiser_id,
                "report_type": "BASIC",  # 基础报表
                "data_level": "AUCTION_ADGROUP",  # 广告组级别数据
                "dimensions": '["adgroup_id","stat_time_day","country_code"]',  # 维度
                "metrics": '["advertiser_id","advertiser_name","campaign_id","campaign_name","adgroup_name","adgroup_download_url","currency","spend","impressions","engagements","conversion"]',
                # 指标
                "start_date": start_date,
                "end_date": end_date,
                "page": page,
                "page_size": 1000  # 最大页面大小
            }

            time.sleep(3)  # 避免请求过于频繁

            response = requests.get(url, headers=headers, params=params)
            result = response.json()

            if result.get("code") != 0:
                logger.info(f"获取广告主 {advertiser_id} 的广告组报表失败: {result.get('message')}")
                break
            else:
                data = result.get("data", {})
                report_data = data.get("list", [])
                all_reports.extend(report_data)

                # 检查分页信息
                page_info = data.get("page_info", {})
                current_page = page_info.get("page", page)
                total_page = page_info.get("total_page", 1)

                logger.info(f"获取广告主 {advertiser_id} 的广告组报表成功，第 {current_page} 页，共 {total_page} 页，本页 {len(report_data)} 条数据")

                # 判断是否还有更多页面
                if current_page >= total_page:
                    has_more = False
                else:
                    page += 1

        logger.info(f"获取广告主 {advertiser_id} 的广告组报表完成，总共 {len(all_reports)} 条数据")

        return all_reports

@log_print
def split_date_range(start_date, end_date, max_days=30):
    """
    将日期范围分割成不超过max_days天的多个时间段

    Args:
        start_date (str): 开始日期，格式为 YYYY-MM-DD
        end_date (str): 结束日期，格式为 YYYY-MM-DD
        max_days (int): 最大天数，默认为30天

    Returns:
        list: 包含(start_date, end_date)元组的列表
    """
    start = datetime.strptime(start_date, '%Y-%m-%d')
    end = datetime.strptime(end_date, '%Y-%m-%d')

    date_ranges = []

    current_start = start
    while current_start <= end:
        # 计算当前段的结束日期
        current_end = current_start + timedelta(days=max_days - 1)
        # 确保不超出总结束日期
        if current_end > end:
            current_end = end

        date_ranges.append((current_start.strftime('%Y-%m-%d'), current_end.strftime('%Y-%m-%d')))
        current_start = current_end + timedelta(days=1)

    return date_ranges

@log_print
def get_all_adgroup_reports(advertisers, all_adviser_ad_groups, start_date=None, end_date=None):
    """
    获取多个广告主下的所有广告组报表

    Args:
        advertisers (list/dict): 广告主列表或单个广告主
        all_adviser_ad_groups (dict): 所有广告组数据
        start_date (str): 开始日期，格式为 YYYY-MM-DD
        end_date (str): 结束日期，格式为 YYYY-MM-DD

    Returns:
        dict: 每个广告主对应的广告组报表数据
    """
    all_reports = {}

    # 处理advertisers可能是字典的情况
    if isinstance(advertisers, dict):
        advertisers_list = [advertisers]
    else:
        advertisers_list = advertisers

    for advertiser in advertisers_list:
        advertiser_id = advertiser.get("advertiser_id") if isinstance(advertiser, dict) else advertiser
        time.sleep(3)
        try:
            # 获取该广告主下的所有广告组ID
            ad_groups = all_adviser_ad_groups.get(str(advertiser_id), [])
            adgroup_ids = [ad_group["adgroup_id"] for ad_group in ad_groups]

            logger.info(f"广告主 {advertiser_id} 下共有 {len(adgroup_ids)} 个广告组")

            # 分段处理日期范围（TikTok API最大支持30天）
            date_ranges = split_date_range(start_date, end_date, max_days=30)
            logger.info(f"日期范围 {start_date} 到 {end_date} 分为 {len(date_ranges)} 个时间段进行查询")

            advitiser_reports = []

            # 对每个时间段进行查询
            for i, (range_start, range_end) in enumerate(date_ranges):
                logger.info(f"查询时间段 {i + 1}/{len(date_ranges)}: {range_start} 到 {range_end}")

                # 分批获取报表数据
                if adgroup_ids and len(adgroup_ids) > 0:
                    reports = get_adgroup_report(advertiser_id, adgroup_ids, range_start, range_end)

                    # 打印前几条数据作为示例
                    if reports and len(reports) > 0:
                        # "dimensions": '["adgroup_id","stat_time_day"]',  # 维度
                        # "metrics": ('["advertiser_id","advertiser_name","campaign_id","campaign_name","spend","adgroup_name",'
                        #            '"adgroup_download_url","currency","spend","impressions","engagements","conversion"]'),

                        # for report in reports[:100]:  # 只显示前3条
                        for report in reports:
                            dimensions = report.get("dimensions", [])
                            metrics = report.get("metrics", [])
                            adgroup_id = dimensions.get("adgroup_id", "")
                            stat_time_day = dimensions.get("stat_time_day", "")
                            country_code = dimensions.get("country_code", "unknown")

                            campaign_id = metrics.get("campaign_id", "")
                            campaign_name = metrics.get("campaign_name", "")
                            advertiser_id = metrics.get("advertiser_id", "")
                            advertiser_name = metrics.get("advertiser_name", "")
                            adgroup_name = metrics.get("adgroup_name", "")
                            currency = metrics.get("currency", "")
                            adgroup_download_url = metrics.get("adgroup_download_url", "")
                            spend = metrics.get("spend", 0)
                            impressions = metrics.get("impressions", 0)
                            engagements = metrics.get("engagements", 0)
                            conversion = metrics.get("conversion", 0)

                            # print(f"  - 日期: {stat_time_day}, 广告组ID: {adgroup_id}, 广告组名称: {adgroup_name}")
                            # print(f"    消耗: {spend}, 展示: {impressions}, 点击: {engagements}, 安装：{conversion}")

                            if (float(spend) > 0 or int(impressions) > 0 or int(engagements) > 0 or int(conversion) > 0):
                                row_dict = {
                                    'report_date': stat_time_day[0:10]
                                    , 'media_platform': 'TikTok Ads'
                                    , 'agent_name': campaign_name.split("_")[0] if len(campaign_name.split("_")) > 1 else ''
                                    , 'account_id': advertiser_id
                                    , 'account_name': advertiser_name
                                    , 'campaign_id': campaign_id
                                    , 'campaign_name': campaign_name
                                    , 'ad_group_id': adgroup_id
                                    , 'ad_group_name': adgroup_name
                                    , 'ad_id': -1
                                    , 'ad_name': ''
                                    , 'ad_status': ''
                                    , 'book_cost': float(spend)
                                    , 'currency': currency
                                    , 'impression_cnt': int(impressions)
                                    , 'click_cnt': int(engagements)
                                    , 'landing_page_urls': ''
                                    , 'ad_conversions_cnt': float(conversion)
                                    , 'report_type': 'ad_group'
                                    , 'hive_load_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                                    , 'country': country_code
                                    , 'ds': end_date
                                }
                                advitiser_reports.append(row_dict)
            all_reports[advertiser_id] = advitiser_reports
        except Exception as e:
            logger.error(f"获取广告主 {advertiser_id} 的广告组报表时出错: {e}")

    return all_reports

@log_print
def main():
    global exe_date
    if sys.platform == 'win32':
        exe_date = '2025-07-30'
        sync_type = 'inc'
        near_date_cnt = 1
        start_report_date='2025-07-21'
    else:
        # args="${EXECUTION_DATE} ${sync_type} ${start_report_date}"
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
                near_date_cnt = (datetime.strptime(exe_date, '%Y-%m-%d') - datetime.strptime(start_report_date,'%Y-%m-%d')).days + 1
        # 如果有第三个参数，则使用第三个参数作为开始拉取日期，并计算出near_date_cnt
        else:
            if start_report_date == '':
                start_report_date = '2024-05-20'
            # 校验start_report_date格式
            try:
                datetime.strptime(start_report_date, '%Y-%m-%d')
            except ValueError:
                raise ValueError("Invalid date format. Expected YYYY-MM-DD.")
            near_date_cnt = (datetime.strptime(exe_date, '%Y-%m-%d') - datetime.strptime(start_report_date,'%Y-%m-%d')).days + 1

    logger.info(f'exe_date:{exe_date} sync_type:{sync_type} near_date_cnt:{near_date_cnt} start_report_date:{start_report_date}  len(sys.argv):{len(sys.argv)} sys.argv:{sys.argv}')

    start_date = (datetime.strptime(exe_date, '%Y-%m-%d') - timedelta(days=near_date_cnt - 1)).strftime('%Y-%m-%d')
    end_date = exe_date
    logger.info(f"开始日期: {start_date},结束日期: {end_date}")

    # 获取广告账号列表
    advertisers = get_advertiser_list()

    if advertisers and len(advertisers)>0:
        # 获取所有广告组
        logger.info("\n开始获取所有广告组...")
        all_adviser_ad_groups = get_all_advertisers_ad_groups(advertisers)

        # 输出汇总信息
        total_ad_groups = sum(len(ad_groups) for ad_groups in all_adviser_ad_groups.values())
        logger.info(f"总共获取到 {total_ad_groups} 个广告组")

        # for advertiser_id, ad_groups in all_adviser_ad_groups.items():
        #     logger.info(f"\n广告主 {advertiser_id} 的广告组列表:")
        #     for ad_group in ad_groups:
        #         logger.info(f"  - 广告组ID: {ad_group['adgroup_id']}, 广告组名称: {ad_group['adgroup_name']}")

        if total_ad_groups > 0:
            # 获取广告组报表
            logger.info("\n开始获取广告组报表...")
            adgroup_reports = get_all_adgroup_reports(advertisers, all_adviser_ad_groups, start_date, end_date)

            reports_data = []
            # 输出汇总信息
            total_reports = sum(len(reports) for reports in adgroup_reports.values())
            logger.info(f"\n总共获取到 {total_reports} 条广告组报表数据")
            for advertiser_id,adgroup_report in adgroup_reports.items():
                # logger.info(f"\n广告主 {advertiser_id} 的广告组报表:")
                for report in adgroup_report:
                    # logger.info(f"  - 广告组: {report}")
                    reports_data.append(report)

            # logger.info(f'exe_date:{exe_date} report_data:{reports_data}')
            ds = '1970-01-01' if sync_type == 'init' else exe_date
            save_to_hive(reports_data, ds)
    else:
        logger.info(f'未查询到广告账号')

if __name__ == '__main__':
    main()

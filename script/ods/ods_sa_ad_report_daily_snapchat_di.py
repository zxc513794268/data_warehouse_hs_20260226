import requests
import logging
import json
from datetime import datetime, timedelta
import time
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType, DoubleType
from pyspark.sql import SparkSession
import sys

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def log_print(func):
    """装饰器：记录函数执行日志"""
    def wrapper(*args, **kwargs):
        logger.info(f"开始执行 {func.__name__}...")
        try:
            result = func(*args, **kwargs)
            logger.info(f"{func.__name__} 执行完成")
            return result
        except Exception as e:
            logger.error(f"{func.__name__} 执行失败: {e}")
            raise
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

    spark = SparkSession.builder.appName(f"ods_sa_ad_report_daily_snapchat_di_{exe_date}").enableHiveSupport().getOrCreate()
    # 创建 DataFrame
    # 将report_data的ds列内容设置为ds
    for d in report_data:
        d['ds'] = ds
    df = spark.createDataFrame(report_data, schema=hive_table_schema)
    df.show()
    hive_table_name = "sahm_ods.ods_sa_ad_report_daily_snapchat_di"
    # 将数据写入已有的Hive 表
    spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
    df.write.mode("overwrite").insertInto(hive_table_name)

@log_print
def get_access_token(client_id, client_secret, refresh_token):
    """
    刷新访问令牌
    """
    url = "https://accounts.snapchat.com/login/oauth2/access_token"
    data = {
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "grant_type": "refresh_token"
    }
    logger.info(url)
    logger.info(data)

    response = requests.post(url, data=data)
    if response.status_code == 200:
        return response.json()["access_token"]
    else:
        logger.error(f"获取令牌失败: {response.text}")
        raise Exception(f"获取令牌失败: {response.text}")

@log_print
def get_organizations_with_ad_accounts(access_token):
    """
    获取组织信息

    Returns:
        dict: 组织信息
    """

    url = "https://adsapi.snapchat.com/v1/me/organizations?with_ad_accounts=true"

    headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/json'
    }

    response = requests.get(url, headers=headers)

    if response.status_code == 200:
        org_data = response.json()
        logger.info(f"成功获取组织信息")
        return org_data
    else:
        logger.error(f"获取组织信息失败: {response.status_code} - {response.text}")
        raise Exception(f"获取组织信息失败: {response.text}")

@log_print
def get_campaigns(access_token, ad_account_id):
    """
    获取广告账号下的所有广告集
    """
    url = f"https://adsapi.snapchat.com/v1/adaccounts/{ad_account_id}/campaigns"
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }

    response = requests.get(url, headers=headers)
    if response.status_code == 200:
        return response.json()["campaigns"]
    else:
        raise Exception(f"获取广告集失败: {response.text}")

@log_print
def get_ad_squads(access_token, ad_account_id):
    """
    获取广告账号下的所有广告组
    """
    url = f"https://adsapi.snapchat.com/v1/adaccounts/{ad_account_id}/adsquads"
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }

    response = requests.get(url, headers=headers)
    if response.status_code == 200:
        return response.json()["adsquads"]
    else:
        raise Exception(f"获取广告组失败: {response.text}")


@log_print
def get_ad_squad_stats(access_token, campaign_id, start_date, end_date):
    """
    获取广告组的报表数据
    """
    """
        curl -H "Authorization: Bearer meowmeow" \
        "https://adsapi.snapchat.com/v1/campaigns/2bbaa6e3-4ddb-4358-9efe-48334952f4aa/stats?
        breakdown=adsquad
        &fields=android_installs,avg_screen_time_millis,attachment_frequency,attachment_quartile_1,
            attachment_quartile_2,attachment_quartile_3,attachment_total_view_time_millis,attachment_uniques,attachment_view_completion,
            frequency,impressions,ios_installs,quartile_1,quartile_2,quartile_3,spend,swipe_up_percent,swipes,total_installs,uniques,view_completion,screen_time_millis
        &granularity=DAY
        &start_time=2016-10-24T07:00:00.000-00:00
        &end_time=2016-10-26T07:00:00.000-00:00"
    """

    url = f"https://adsapi.snapchat.com/v1/campaigns/{campaign_id}/stats"
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }

    # 构建查询参数
    params = {
        "breakdown": "adsquad",
        "action_report_time":"impression",
        "swipe_up_attribution_window":"28_DAY",
        "view_attribution_window":"none",
        "start_time": f"{start_date}T00:00:00.000+03:00",  # 格式: YYYY-MM-DD
        "end_time": f"{end_date}T00:00:00.000+03:00",      # 格式: YYYY-MM-DD
        "granularity": "DAY",     # 可选: HOUR, DAY, TOTAL
        "report_dimension": "country",
        "fields": "android_installs,ios_installs,total_installs,spend,impressions,swipes"
    }

    response = requests.get(url, headers=headers, params=params)
    if response.status_code == 200:
        return response.json()["timeseries_stats"]
    else:
        raise Exception(f"获取{campaign_id}广告组报表失败: {response.text}")


@log_print
def get_ad_squad_stats_page(access_token, campaign_id, start_date, end_date):
    """
    获取分页统计数据
    """
    url = f"https://adsapi.snapchat.com/v1/campaigns/{campaign_id}/stats"

    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }

    params = {
        "breakdown": "adsquad",
        "start_time": f"{start_date}T00:00:00.000+03:00",  # 格式: YYYY-MM-DD
        "end_time": f"{end_date}T00:00:00.000+03:00",      # 格式: YYYY-MM-DD
        "granularity": "DAY",     # 可选: HOUR, DAY, TOTAL
        "fields": "android_installs,ios_installs,total_installs,spend,impressions,swipes",
        "limit": 5  # 最大限制
    }

    all_stats = []
    next_url = url

    while next_url:
        response = requests.get(next_url, headers=headers, params=params if next_url == url else None)

        if response.status_code == 200:
            data = response.json()
            # 根据粒度添加数据
            if "total_stats" in data:
                all_stats.extend(data["total_stats"])
            elif "timeseries_stats" in data:
                all_stats.extend(data["timeseries_stats"])

            # 检查是否有下一页
            if "paging" in data and "next_link" in data["paging"]:
                next_url = data["paging"]["next_link"]
                logger.info(f"获取下一页: {next_url}")
                # 清除params，因为next_link已包含所有参数
                params = None
            else:
                next_url = None
        else:
            raise Exception(f"API请求失败: {response.status_code} - {response.text}")

    return all_stats

@log_print
def generate_date_periods(start_date, end_date, period_days=10):
    """
    生成日期时间段列表

    Args:
        start_date (str): 开始日期 YYYY-MM-DD
        end_date (str): 结束日期 YYYY-MM-DD
        period_days (int): 每个周期的天数，默认10天

    Returns:
        list: 日期时间段列表 [(start_date, end_date), ...]
    """
    start = datetime.strptime(start_date, '%Y-%m-%d')
    end = datetime.strptime(end_date, '%Y-%m-%d')

    periods = []
    current_start = start

    while current_start <= end:
        # 计算当前周期的结束日期
        current_end = current_start + timedelta(days=period_days - 1)
        # 确保不超出总结束日期
        if current_end > end:
            current_end = end

        # 添加时间段（需要加1天以满足API要求）
        period_end_plus_one = current_end + timedelta(days=1)
        periods.append((
            current_start.strftime('%Y-%m-%d'),
            period_end_plus_one.strftime('%Y-%m-%d')
        ))

        # 移动到下一个周期
        current_start = current_end + timedelta(days=1)

    return periods

@log_print
def fetch_snapchat_data(access_token, start_date, end_date, period_days):
    """
    完整获取Snapchat广告数据的流程（包含广告组数据）
    """
    try:
        # 1. 获取所有组织&广告账号
        org_with_ad_accounts = {}
        ad_accounts = []
        organizations = get_organizations_with_ad_accounts(access_token)

        if not organizations:
            logger.info("未获取到组织数据")
            return

        logger.info("Snapchat组织和广告账户信息:")
        logger.info("=" * 60)

        for organization in organizations.get('organizations',[]):
            org = organization.get('organization')
            if org:
                logger.info(f"组织ID: {org['id']} - 组织名称: {org['name']}")
                logger.info("-" * 40)
                org_with_ad_accounts[org['id']] = []
                if org['ad_accounts']:
                    for account in org['ad_accounts']:
                        org_with_ad_accounts[org['id']].append(account['id'])
                        ad_accounts.append({"id":account['id'],"name":account['name'],"currency":account['currency']})
                        logger.info(f"  广告账户ID: {account['id']} - 广告账户名称: {account['name']} - 状态: {account['status']} - 货币: {account['currency']}")
                        logger.info("  " + "-" * 25)
                else:
                    logger.info("  该组织下无广告账户")

                logger.info("=" * 60)

        # logger.info(org_with_ad_accounts)
        # logger.info(ad_accounts)

        # 存储所有数据
        all_data = []

        # 生成时间段列表（每10天一个周期）
        date_periods = generate_date_periods(start_date, end_date, period_days)
        logger.info(f"生成的时间段: {date_periods}")

        # 2.遍历每个广告账号
        for account in ad_accounts:
            account_id = account["id"]
            account_name = account.get("name", "Unknown")
            currency = account.get("currency", "Unknown")

            logger.info(f"  处理广告账号: {account_name} ({account_id})")

            # 3. 获取广告集
            time.sleep(2)
            campaigns = get_campaigns(access_token, account_id)
            campaign_ids = [{"campaign_id":campaign["campaign"]["id"],"campaign_name":campaign["campaign"]["name"]} for campaign in campaigns]
            logger.info(campaign_ids)

            # 4. 获取广告组
            time.sleep(2)
            ad_squads = get_ad_squads(access_token, account_id)
            # ad_groups = [{"adgroup_id":ad_squad["adsquad"]["id"],"adgroup_name":ad_squad["adsquad"]["name"]} for ad_squad in ad_squads]
            ad_groups = {}
            for ad_squad in ad_squads:
                ad_groups[ad_squad["adsquad"]["id"]] = ad_squad["adsquad"]["name"]
            logger.info(ad_groups)

            # 5. 按时间段循环获取数
            # end_time = (datetime.now() + timedelta(days=1)).strftime("%Y-%m-%d")
            # start_time = (datetime.now() - timedelta(days=3)).strftime("%Y-%m-%d")
            for period_start, period_end in date_periods:
                logger.info(f"处理时间段: {period_start} 到 {period_end}")

                for campaign in campaign_ids:
                    campaign_id = campaign["campaign_id"]
                    campaign_name = campaign["campaign_name"]
                    time.sleep(2)
                    # 获取广告组统计数据
                    ad_squad_stats = get_ad_squad_stats(access_token, campaign_id, period_start, period_end)
                    # ad_squad_stats = get_ad_squad_stats_page(access_token, campaign_id, start_time, end_time)

                    # 解析统计数据
                    for item in ad_squad_stats:
                        timeseries_stat = item["timeseries_stat"]
                        if timeseries_stat:
                            breadkown_stats = timeseries_stat["breakdown_stats"]
                            if breadkown_stats:
                                adsquads = breadkown_stats["adsquad"]
                                for adsquad in adsquads:
                                    timeseries = adsquad['timeseries']
                                    if timeseries:
                                        for timeseries_item in timeseries:
                                            report_time = timeseries_item['start_time']
                                            dimension_stats = timeseries_item['dimension_stats']
                                            for stats in dimension_stats:
                                                if stats:
                                                    ad_squad_stat = {
                                                        "report_date":report_time[0:10],
                                                        "media_platform": "Snapchat Ads",
                                                        "agent_name": campaign_name.split("_")[0] if len(campaign_name.split("_")) > 1 else '',
                                                        "account_id":account_id,
                                                        "account_name":account_name,
                                                        "campaign_id":campaign_id,
                                                        "campaign_name":campaign_name,
                                                        "ad_group_id": adsquad['id'],
                                                        "ad_group_name": ad_groups.get(adsquad['id']),
                                                        "ad_id":-1,
                                                        "ad_name":"",
                                                        "ad_stauts":"",
                                                        "book_cost": round(float(stats['spend']) / 1000000,2) if stats['spend'] else 0.0,
                                                        # "book_cost": float(stats['spend']) if stats['spend'] else 0.0,
                                                        "currency": currency,
                                                        "impression_cnt": int(stats['impressions']) if stats['impressions'] else 0,
                                                        "click_cnt": int(stats.get('swipes', 0)),
                                                        "landing_page_urls": "",
                                                        "ad_conversions_cnt": float(stats['total_installs']) if stats['total_installs'] else 0.0,
                                                        "report_type":"ad_group",
                                                        "hive_load_time": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                                                        'country': stats['country'].upper() if stats['country'] else '',
                                                        'ds': exe_date
                                                    }
                                                    logger.info(f"  {ad_squad_stat}")
                                                    logger.info("  " + "-" * 25)

                                                    all_data.append(ad_squad_stat)

        return all_data

    except Exception as e:
        logger.info(f"获取数据时出错: {str(e)}")
        return None


# 使用示例
if __name__ == "__main__":
    # 配置参数（应从环境变量或配置文件中获取）
    # CLIENT_ID = "ed090551-8697-4975-a523-8038d5f8ef04"
    # CLIENT_SECRET = "e93a81b8965fb23bfcd9"
    # REFRESH_TOKEN = "hCgwKCjE3NTEzMDY0MDASpQEG3TVKO3MTEMEh1L5nTbCJAwDIjgG_pSwyiQ-7-OLwnbf8Yhh7ygfeVCdcgN3zOPzoldgajEICZvSg5oBKnNe0B2mlCLvVWbaXhMlBofNGTYdYnNVClViozYIW9iKZhTfecqBQ68RkfBNhz3DRdjNbISsDgHnDJTmzuO48jZQJlwgGjHIUZlkK4zA7R93cnuhL4ewxFG-BjvQsNnH6R5q9yqDxgw4"

    # CLIENT_ID = "8174377f-b609-4fbe-94b7-3fadc2fda226"
    # CLIENT_SECRET = "f908db604346eda383d0"
    # REFRESH_TOKEN = "hCgwKCjE3NTEzMDY0MDASpQFRb1IsZ5YYOvIvv9CtCfefEDZN7AgISp4phpKOGCpFAixvJHHqFDeWG0XwDmjUX5EYzIFAjBdLPqGf2DNNNMeRn3ZqZo7zPho0y7ykPImyrdry7RobEk3QKwkI8E18OoaX14OtcU7je7nfIbNSydzLDX93CC-gYe7Ih5XzYoV-UhC43I-J4VosU9VgczZsX6DKstwP96wzG8hfOAUIjBznxwSyVU0"

    period_days = 5

    global exe_date,CLIENT_ID,CLIENT_SECRET,REFRESH_TOKEN
    if sys.platform == 'win32':
        exe_date = '2025-07-30'
        sync_type = 'inc'
        near_date_cnt = 1
        start_report_date = '2025-07-20'
    else:
        # args="${EXECUTION_DATE} ${sync_type} ${start_report_date}"
        exe_date = sys.argv[1]
        sync_type = sys.argv[2]
        if len(sys.argv) > 6:
            start_report_date = sys.argv[3]
            CLIENT_ID = sys.argv[4]
            CLIENT_SECRET = sys.argv[5]
            REFRESH_TOKEN = sys.argv[6]
        else:
            start_report_date = ''
            CLIENT_ID = sys.argv[3]
            CLIENT_SECRET = sys.argv[4]
            REFRESH_TOKEN = sys.argv[5]

        logger.info(f"CLIENT_ID:{CLIENT_ID},CLIENT_SECRET:{CLIENT_SECRET},REFRESH_TOKEN:{REFRESH_TOKEN}")

        # exe_date是1号拉35天数据，否则拉7天数据
        if sync_type == 'inc':
            if start_report_date == '':
                date_day = int(exe_date.split('-')[2])
                if date_day == 1:
                    near_date_cnt = 35
                else:
                    near_date_cnt = 7
            else:
                near_date_cnt = (datetime.strptime(exe_date, '%Y-%m-%d') - datetime.strptime(start_report_date,
                                                                                             '%Y-%m-%d')).days + 1
        # 如果有第三个参数，则使用第三个参数作为开始拉取日期，并计算出near_date_cnt
        else:
            if start_report_date == '':
                start_report_date = '2024-05-20'
            # 校验start_report_date格式
            try:
                datetime.strptime(start_report_date, '%Y-%m-%d')
            except ValueError:
                raise ValueError("Invalid date format. Expected YYYY-MM-DD.")
            near_date_cnt = (datetime.strptime(exe_date, '%Y-%m-%d') - datetime.strptime(start_report_date,
                                                                                         '%Y-%m-%d')).days + 1

    logger.info(f'exe_date:{exe_date} sync_type:{sync_type} near_date_cnt:{near_date_cnt} start_report_date:{start_report_date}  len(sys.argv):{len(sys.argv)} sys.argv:{sys.argv}')

    start_date = (datetime.strptime(exe_date, '%Y-%m-%d') - timedelta(days=near_date_cnt - 1)).strftime('%Y-%m-%d')
    end_date = exe_date
    logger.info(f"开始日期: {start_date},结束日期: {end_date}")

    # 1. 获取访问令牌
    access_token = get_access_token(CLIENT_ID, CLIENT_SECRET, REFRESH_TOKEN)


    # 获取数据
    adgroup_reports = fetch_snapchat_data(access_token, start_date, end_date, period_days)

    if adgroup_reports:
        logger.info(f"成功获取 {len(adgroup_reports)} 个广告账号的数据")
        # logger.info(f'exe_date:{exe_date} report_data:{reports_data}')
        ds = '1970-01-01' if sync_type == 'init' else exe_date
        save_to_hive(adgroup_reports, ds)
    else:
        logger.info("获取数据失败")

    # date_periods = generate_date_periods('2025-08-01','2025-08-31')
    # print(date_periods)





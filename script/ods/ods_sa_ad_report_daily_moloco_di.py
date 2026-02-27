import requests
import json
from pyspark.sql import SparkSession
import time
from datetime import datetime, timedelta
import sys
import logging
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType, DoubleType

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging_formatter = logging.Formatter(LOG_FORMAT)
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)

exe_date = ''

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

    spark = SparkSession.builder.appName(f"ods_sa_ad_report_daily_moloco_di_{exe_date}").enableHiveSupport().getOrCreate()
    # 创建 DataFrame
    # 将report_data的ds列内容设置为ds
    for d in report_data:
        d['ds'] = ds
    df = spark.createDataFrame(report_data, schema=hive_table_schema)
    df.show()
    hive_table_name = "sahm_ods.ods_sa_ad_report_daily_moloco_di"
    # 将数据写入已有的Hive 表
    spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
    df.write.mode("overwrite").insertInto(hive_table_name)

class MolocoAPI:
    def __init__(self, api_key, base_url="https://api.moloco.cloud/cm/v1", api_version=None):
        self.api_key = api_key
        self.base_url = base_url
        self.api_version = api_version  # 添加API版本控制
        self.access_token = None
        self.token_expiry = None
        self.rate_limit_reset_time = None
        self.rate_limit_remaining = None

    def _get_headers(self):
        """
        获取通用请求头
        """
        headers = {
            "Content-Type": "application/json"
        }

        # 如果指定了API版本，则添加到请求头
        if self.api_version:
            headers["Moloco-Cloud-Api-Version"] = self.api_version

        # 如果已有访问令牌，则添加到请求头
        if self.access_token:
            headers["Authorization"] = f"Bearer {self.access_token}"

        return headers

    def _handle_rate_limit(self, response):
        """
        处理速率限制
        """
        if 'X-Rate-Limit-Reset' in response.headers:
            self.rate_limit_reset_time = int(response.headers['X-Rate-Limit-Reset'])

        if 'X-Rate-Limit-Remaining' in response.headers:
            self.rate_limit_remaining = int(response.headers['X-Rate-Limit-Remaining'])

        # 如果达到速率限制，等待重置时间
        if response.status_code == 429 or (self.rate_limit_remaining is not None and self.rate_limit_remaining <= 0):
            if self.rate_limit_reset_time:
                sleep_time = max(self.rate_limit_reset_time - int(datetime.utcnow().timestamp()), 0)
                time.sleep(sleep_time + 1)  # 额外等待1秒确保重置
            else:
                # 如果没有重置时间信息，等待默认时间
                time.sleep(60)  # 等待1分钟

    def _handle_api_error(self, response):
        """
        处理API错误响应
        """
        try:
            error_data = response.json()
            error_message = error_data.get('message', 'Unknown error')
            error_code = error_data.get('code', 'Unknown')
            error_log_id = None
            error_reason = None
            error_context = None

            # 提取详细错误信息
            if 'details' in error_data and error_data['details']:
                detail = error_data['details'][0]
                error_log_id = detail.get('error_log_id')
                error_reason = detail.get('reason')
                error_context = detail.get('context', {})

            # 构造详细的错误信息
            detailed_message = f"API Error {error_code}: {error_message}"
            if error_reason:
                detailed_message += f" (Reason: {error_reason})"
            if error_context:
                context_items = [f"{k}: {v}" for k, v in error_context.items()]
                detailed_message += f" [Context: {', '.join(context_items)}]"
            if error_log_id:
                detailed_message += f" [Error ID: {error_log_id}]"

            return detailed_message
        except Exception:
            # 如果无法解析JSON错误响应，返回原始错误文本
            return f"API Error: {response.text}"

    def _make_request(self, method, url, **kwargs):
        """
        发起API请求并处理速率限制
        """
        max_retries = 3
        retry_count = 0

        while retry_count < max_retries:
            if not self.access_token:
                self.get_access_token()

            headers = self._get_headers()
            if 'headers' in kwargs:
                headers.update(kwargs['headers'])
            kwargs['headers'] = headers

            try:
                # 发起请求
                if method.lower() == 'get':
                    response = requests.get(url, **kwargs)
                elif method.lower() == 'post':
                    response = requests.post(url, **kwargs)
                else:
                    raise ValueError(f"Unsupported HTTP method: {method}")

                self._handle_rate_limit(response)

                # 如果不是速率限制错误，直接返回响应
                if response.status_code != 429:
                    if response.status_code != 200:
                        error_message = self._handle_api_error(response)
                        raise Exception(error_message)
                    return response

            except requests.exceptions.RequestException as e:
                # 处理网络异常
                if retry_count == max_retries - 1:
                    raise Exception(f"Network error after {max_retries} attempts: {str(e)}")

            retry_count += 1
            if retry_count < max_retries:
                time.sleep(2 ** retry_count)  # 指数退避

        return response

    @log_print
    def get_access_token(self):
        """
        获取访问token
        API地址: POST /auth/token
        """
        url = f"{self.base_url}/auth/tokens"

        payload = {
            "api_key": self.api_key
        }

        headers = self._get_headers()  # 使用统一的请求头方法

        response = requests.post(url, json=payload, headers=headers)

        if response.status_code == 200:
            data = response.json()
            self.access_token = data.get("token")
            # 注意：如果您未能包含访问令牌、包含了错误的令牌或您的令牌已过期，您的API请求将被拒绝。
            # 访问令牌有效期为16小时，您必须在令牌过期前使用API密钥创建新令牌
            self.token_expiry = datetime.now()
            return self.access_token
        else:
            raise Exception(f"获取token失败: {response.text}")

    @log_print
    def get_ad_accounts(self):
        """
        获取所有广告账号
        API地址: GET /v1/ad-accounts
        """
        # if not self.access_token:
        #     self.get_access_token()

        url = f"{self.base_url}/ad-accounts"

        # headers = self._get_headers()  # 使用统一的请求头方法


        # response = requests.get(url, headers=headers)

        response = self._make_request('get', url)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"获取广告账号失败: {response.text}")

    @log_print
    def get_campaigns(self, ad_account_id, fetch_option=None):
        """
        获取广告系列
        API地址: GET /v1/campaigns
        参数:
        - ad_account_id: 广告账号ID(必填)
        - fetch_option: 获取选项(可选)
          - FETCH_ALL: 获取所有广告系列（包括已删除的）
          - FETCH_ONLY_DELETED: 仅获取已删除的广告系列
          - 默认: 仅获取有效的广告系列
        """
        # if not self.access_token:
        #     self.get_access_token()

        url = f"{self.base_url}/campaigns"

        # headers = self._get_headers()  # 使用统一的请求头方法

        params = {
            "ad_account_id": ad_account_id
        }

        if fetch_option:
            params["fetch_option"] = fetch_option

        # response = requests.get(url, headers=headers, params=params)

        response = self._make_request('get', url, params=params)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"获取广告系列失败: {response.text}")

    @log_print
    def get_ad_groups(self, ad_account_id, inquiry_option=None):
        """
        获取广告组
        API地址: GET /v1/ad-groups
        参数:
        - ad_account_id: 广告账号ID(必填)
        - inquiry_option: 查询选项(可选)
          - INQUIRY_ENTITY: 仅返回广告组基本信息
          - INQUIRY_OVERVIEW: 返回广告组概览信息
          - INQUIRY_ALL: 返回广告系组完整信息
        """
        # if not self.access_token:
        #     self.get_access_token()

        url = f"{self.base_url}/ad-groups"

        # headers = self._get_headers()  # 使用统一的请求头方法

        params = {
            "ad_account_id": ad_account_id
        }

        if inquiry_option:
            params["inquiry_option"] = inquiry_option

        # response = requests.get(url, headers=headers, params=params)

        response = self._make_request('get', url, params=params)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"获取广告组失败: {response.text}")

    @log_print
    def get_analytics_detail(self, payload):
        """
        获取详细的分析数据 (AnalyticsDetail API)
        API地址: POST /analytics-detail
        """
        # url = f"{self.base_url}/analytics-detail"
        url = f"{self.base_url}/analytics-overview"

        response = self._make_request('post', url, json=payload)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"获取详细分析数据失败: {response.text}")


def main():
    global exe_date
    if sys.platform == 'win32':
        exe_date = '2025-08-24'
        sync_type = 'inc'
        near_date_cnt = 1
        start_report_date = '2025-07-01'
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

    logger.info(
        f'exe_date:{exe_date} sync_type:{sync_type} near_date_cnt:{near_date_cnt} start_report_date:{start_report_date}  len(sys.argv):{len(sys.argv)} sys.argv:{sys.argv}')

    start_date = (datetime.strptime(exe_date, '%Y-%m-%d') - timedelta(days=near_date_cnt - 1)).strftime('%Y-%m-%d')
    end_date = exe_date
    logger.info(f"开始日期: {start_date},结束日期: {end_date}")

    # 初始化API客户端
    api_client = MolocoAPI(
        api_key="ca_vWgXjE75bgLTfaz93uLI0iA6GVfWCYjb13W6T"
    )

    report_data = []

    try:
        # 1. 获取访问token
        token = api_client.get_access_token()
        logger.info(f"Access Token: {token}")

        # 2. 获取广告账号
        accounts = api_client.get_ad_accounts()
        ad_accounts = {}

        for account in accounts.get("ad_accounts", []):
            logger.info("广告账号列表:")
            ad_accounts[account['id']] = {"ad_account_id": account['id'], "ad_account_name": account['title'], "currency": account['currency']}
            logger.info(f"  - ID: {account['id']}, Name: {account['title']}, Currency: {account['currency']}")

            ad_account_id = account['id']

            # 3. 获取广告系列
            # campaigns = api_client.get_campaigns(ad_account_id, fetch_option = "FETCH_ALL")
            # logger.info("\n广告系列列表:")
            # for campaign in campaigns.get("campaigns", []):
            #     logger.info(f"  - ID: {campaign['id']}, Name: {campaign['title']}, State: {campaign['state']}, Currency: {campaign['currency']}")

            # 4. 获取广告组
            # ad_groups = api_client.get_ad_groups(ad_account_id, inquiry_option="INQUIRY_ENTITY")
            # logger.info("\n广告组列表:")
            # for ad_group in ad_groups.get("ad_groups", []):
            #     logger.info(f"  - ID: {ad_group['id']}, Name: {ad_group['title']}, State: {ad_group['enabling_state']}")

            # 5. 获取广告系/广告组等列表报表
            # start_date = "2025-07-01"
            # end_date = "2025-08-24"

            payload = {
                "date_range": {
                    "start": start_date,
                    "end": end_date
                },
                "ad_account_id": ad_account_id,
                "dimensions": ["DATE", "AD_ACCOUNT_ID", "AD_ACCOUNT_TITLE", "AD_ACCOUNT_CURRENCY", "CAMPAIGN_ID",
                               "CAMPAIGN_TITLE", "AD_GROUP_ID", "AD_GROUP_TITLE", "CAMPAIGN_BID_COUNTRY"],
                "metrics": ["SPEND", "CLICKS", "INSTALLS","IMPRESSIONS"],
                "limit": "10000"
            }

            ad_group_report = api_client.get_analytics_detail(payload)
            logger.info("\n广告组报表:")
            for report in ad_group_report.get("rows", []):
                row_dict = {
                    'report_date': report["date"]
                    , 'media_platform': 'Moloco Ads'
                    , 'agent_name': report["campaign"]["title"].split("_")[0] if len(
                        report["campaign"]["title"].split("_")) > 1 else ''
                    , 'account_id': report["ad_account"]["id"]
                    , 'account_name': report["ad_account"]["title"]
                    , 'campaign_id': report["campaign"]["id"]
                    , 'campaign_name': report["campaign"]["title"]
                    , 'ad_group_id': report["ad_group"]["id"]
                    , 'ad_group_name': report["ad_group"]["title"]
                    , 'ad_id': -1
                    , 'ad_name': ''
                    , 'ad_status': ''
                    , 'book_cost': float(report["metric"].get("spend", 0.0))
                    , 'currency': report["ad_account"]["currency"]
                    , 'impression_cnt': int(report["metric"].get("impressions", 0))
                    , 'click_cnt': int(report["metric"].get("clicks", 0))
                    , 'landing_page_urls': ''
                    , 'ad_conversions_cnt': float(report["metric"].get("installs", 0.0))
                    , 'report_type': 'ad_group'
                    , 'hive_load_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    , 'country': report["campaign"]["bid_country"]
                    , 'ds': exe_date
                }
                report_data.append(row_dict)
                logger.info(row_dict)


        ds = '1970-01-01' if sync_type == 'init' else exe_date
        save_to_hive(report_data, ds)

    except Exception as e:
        logger.info(f"错误: {e}")

# 使用示例
if __name__ == "__main__":
    main()




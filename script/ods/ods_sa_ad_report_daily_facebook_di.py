import requests
import json
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
import time
import sys
import logging
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType, DoubleType
from pyspark.sql import SparkSession

LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging_formatter = logging.Formatter(LOG_FORMAT)
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)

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

    spark = SparkSession.builder.appName(f"ods_sa_ad_report_daily_facebook_di_{exe_date}").enableHiveSupport().getOrCreate()
    # 创建 DataFrame
    # 将report_data的ds列内容设置为ds
    for d in report_data:
        d['ds'] = ds
    df = spark.createDataFrame(report_data, schema=hive_table_schema)
    df.show()
    hive_table_name = "sahm_ods.ods_sa_ad_report_daily_facebook_di"
    # 将数据写入已有的Hive 表
    spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
    df.write.mode("overwrite").insertInto(hive_table_name)


class MetaAdsAnalyzer:
    """
    Meta广告平台数据分析器
    用于获取广告账户、广告系列、广告组及其统计数据
    """

    def __init__(self, access_token: str, api_version: str = "v18.0"):
        """
        初始化Meta广告API客户端

        Args:
            access_token (str): Meta广告API访问令牌
            api_version (str): API版本，默认为v18.0
        """
        self.access_token = access_token
        self.api_version = api_version
        self.base_url = f"https://graph.facebook.com/{self.api_version}"
        self.headers = {
            'Authorization': f'Bearer {access_token}',
            'Content-Type': 'application/json'
        }
        self.rate_limit_pause = 1  # 请求间隔（秒）

    @log_print
    def get_ad_accounts(self) -> List[Dict[Any, Any]]:
        """
        获取所有广告账户（原始方法）

        Returns:
            List[Dict]: 广告账户列表
        """
        url = f"{self.base_url}/me/adaccounts"
        params = {
            'fields': 'account_id,name,account_status,currency',
            'limit': 100
        }

        try:
            time.sleep(self.rate_limit_pause)
            response = requests.get(url, params=params, headers=self.headers)
            response.raise_for_status()
            data = response.json()
            return data.get('data', [])
        except Exception as e:
            logger.info(f"获取广告账户失败: {e}")
            return []

    @log_print
    def get_campaigns(self, account_id: str) -> List[Dict[Any, Any]]:
        """
        获取指定广告账户下的所有广告系列

        Args:
            account_id (str): 广告账户ID

        Returns:
            List[Dict]: 广告系列列表
        """
        url = f"{self.base_url}/act_{account_id}/campaigns"
        params = {
            'fields': 'id,name,status,effective_status',
            'limit': 100
        }

        try:
            time.sleep(self.rate_limit_pause)
            response = requests.get(url, params=params, headers=self.headers)
            response.raise_for_status()
            data = response.json()
            return data.get('data', [])
        except Exception as e:
            logger.info(f"获取广告系列失败 (账户ID: {account_id}): {e}")
            return []

    @log_print
    def get_adsets(self, account_id: str, campaign_id: Optional[str] = None) -> List[Dict[Any, Any]]:
        """
        获取指定广告账户下的所有广告组

        Args:
            account_id (str): 广告账户ID
            campaign_id (str, optional): 广告系列ID，如果指定则只获取该系列下的广告组

        Returns:
            List[Dict]: 广告组列表
        """
        all_adsets = []
        url = f"{self.base_url}/act_{account_id}/adsets"
        fields = 'id,name,campaign_id,status,effective_status,daily_budget,lifetime_budget,start_time,end_time'
        params = {
            'fields': fields,
            'limit': 1000,
            'effective_status': json.dumps(["ACTIVE",
                                                         "PAUSED",
                                                         # "DELETED"
                                                         "PENDING_REVIEW",
                                                         "DISAPPROVED",
                                                         "PREAPPROVED",
                                                         "PENDING_BILLING_INFO",
                                                         "CAMPAIGN_PAUSED",
                                                         "ARCHIVED",
                                                         "ADSET_PAUSED",
                                                         "IN_PROCESS",
                                                         "WITH_ISSUES"
                                                         ])
        }

        # 如果指定了广告系列ID，则添加过滤条件
        if campaign_id:
            params['filtering'] = json.dumps([{
                'field': 'campaign.id',
                'operator': 'IN',
                'value': [campaign_id]
            }])

        try:
            while url:
                time.sleep(self.rate_limit_pause)
                response = requests.get(url, params=params, headers=self.headers)
                response.raise_for_status()
                data = response.json()

                # 获取当前页的数据
                current_data = data.get('data', [])
                all_adsets.extend(current_data)

                # 获取分页信息
                paging = data.get('paging', {})
                next_url = paging.get('next')

                # 如果有下一页，更新URL和参数
                if next_url:
                    url = next_url
                    params = {}  # 下一页URL已包含所有参数
                    logger.info(f"获取广告组 (账户ID: {account_id}): 已获取 {len(all_adsets)} 个广告组，继续获取下一页...")
                else:
                    url = None  # 没有更多页面
                    logger.info(
                        f"获取广告组 (账户ID: {account_id}): 已获取 {len(all_adsets)} 个广告组，已获取完毕")

            logger.info(f"获取广告组成功 (账户ID: {account_id}): 共{len(all_adsets)}个广告组")
            return all_adsets

        except Exception as e:
            logger.info(f"获取广告组失败 (账户ID: {account_id}): {e}")
            return []

    @log_print
    def get_adset_insights(self, account_id: str, adset_ids: List[str],
                           start_date: str, end_date: str) -> List[Dict[Any, Any]]:
        """
        获取广告组的详细统计数据（按天统计）

        Args:
            account_id (str): 广告账户ID
            adset_ids (List[str]): 广告组ID列表
            start_date (str): 开始日期 (YYYY-MM-DD)
            end_date (str): 结束日期 (YYYY-MM-DD)

        Returns:
            List[Dict]: 广告组统计数据列表
        """
        all_insights = []
        url = f"{self.base_url}/act_{account_id}/insights"
        params = {
            'level': 'adset',
            'fields': ','.join([
                'account_currency',
                'account_id',
                'account_name',
                'campaign_id',
                'campaign_name',
                'adset_id',
                'adset_name',
                'date_start',
                'date_stop',
                'impressions',
                'clicks',
                'spend',
                'actions'
            ]),
            'breakdowns': ['country'],
            'time_increment':1,
            'time_range': json.dumps({
                'since': start_date,
                'until': end_date
            }),
            'limit': 1000
        }

        # 添加广告组过滤条件
        if adset_ids:
            # 由于URL长度限制，可能需要分批处理
            params['filtering'] = json.dumps([{
                    'field': 'adset.id',
                    'operator': 'IN',
                    'value': adset_ids[:50]  # 限制每次请求的广告组数量
                },
                {
                    'field': 'adset.effective_status',
                    'operator': 'IN',
                    'value': ["ACTIVE",
                              "PAUSED",
                              # "DELETED"
                              "PENDING_REVIEW",
                              "DISAPPROVED",
                              "PREAPPROVED",
                              "PENDING_BILLING_INFO",
                              "CAMPAIGN_PAUSED",
                              "ARCHIVED",
                              "ADSET_PAUSED",
                              "IN_PROCESS",
                              "WITH_ISSUES"
                              ]
                }
            ])

        try:
            while url:
                time.sleep(self.rate_limit_pause)
                response = requests.get(url, params=params, headers=self.headers)
                # 检查速率限制
                self._check_rate_limit(response)
                response.raise_for_status()
                data = response.json()

                # 获取当前页的数据
                current_data = data.get('data', [])
                all_insights.extend(current_data)

                # 获取分页信息
                paging = data.get('paging', {})
                next_url = paging.get('next')

                # 如果有下一页，更新URL和参数
                if next_url:
                    url = next_url
                    params = {}  # 下一页URL已包含所有参数
                    logger.info(
                        f"获取广告组统计数据 (账户ID: {account_id}): 已获取 {len(all_insights)} 条记录，继续获取下一页...")
                else:
                    url = None  # 没有更多页面
                    logger.info(
                        f"获取广告组统计数据 (账户ID: {account_id}): 已获取 {len(all_insights)} 条记录，已获取完毕")

            logger.info(f"获取广告组统计数据成功: 共{len(all_insights)}条记录")
            return all_insights
        except Exception as e:
            logger.info(f"获取广告组统计数据失败: {e}")
            return []

    @log_print
    def _check_rate_limit(self, response):
        """
        检查并处理速率限制
        """
        try:
            throttle_header = response.headers.get('x-fb-ads-insights-throttle')
            if throttle_header:
                throttle_info = json.loads(throttle_header)
                app_util_pct = throttle_info.get('app_id_util_pct', 0)
                acc_util_pct = throttle_info.get('acc_id_util_pct', 0)

                # 如果使用率超过80%，增加等待时间
                if app_util_pct > 80 or acc_util_pct > 80:
                    wait_time = self.rate_limit_pause * 2
                    logger.info(f"检测到高负载 ({app_util_pct}%/{acc_util_pct}%)，增加等待时间到 {wait_time} 秒")
                    self.rate_limit_pause = wait_time
                elif self.rate_limit_pause > 1:
                    # 逐渐减少等待时间
                    self.rate_limit_pause = max(1, self.rate_limit_pause * 0.9)
        except:
            pass

    @log_print
    def get_all_adset_insights(self, account_id: str, start_date: str, end_date: str) -> List[Dict[Any, Any]]:
        """
        获取广告账户下所有广告组的统计数据

        Args:
            account_id (str): 广告账户ID
            start_date (str): 开始日期 (YYYY-MM-DD)
            end_date (str): 结束日期 (YYYY-MM-DD)

        Returns:
            List[Dict]: 所有广告组统计数据
        """
        # 首先获取所有广告组ID
        adsets = self.get_adsets(account_id)
        adset_ids = [adset['id'] for adset in adsets]

        # for adset in adsets:
        #     logger.info(f"获取广告组{adset['id']} - {adset['name']} 的信息...")
        #     logger.info(adset)

        if not adset_ids:
            logger.info(f"账户 {account_id} 下没有找到广告组")
            return []

        # 分批获取统计数据（每次最多50个广告组）
        all_insights = []
        batch_size = 50

        for i in range(0, len(adset_ids), batch_size):
            batch_ids = adset_ids[i:i + batch_size]
            insights = self.get_adset_insights(account_id, batch_ids, start_date, end_date)
            all_insights.extend(insights)

        return all_insights

    @log_print
    def print_report(self, data: List[Dict[Any, Any]]):
        """
        打印数据报告

        Args:
            data (List[Dict]): 处理后的数据
        """
        if not data:
            logger.info("没有数据可显示")
            return

        logger.info("\n=== Meta广告平台数据报告 ===")
        # logger.info(f"{'日期':<12} {'广告系列名称':<20} {'广告组名称':<20} "
        #       f"{'展示量':<10} {'点击量':<8} {'CTR':<8} {'花费':<10} "
        #       f"{'转化数':<8} {'转化率':<8} {'单次转化成本':<12}")
        # logger.info("-" * 140)
        #
        # for item in data:
        #     logger.info(f"{item['date']:<12} "
        #           f"{item['campaign_name'][:18]:<20} "
        #           f"{item['adset_name'][:18]:<20} "
        #           f"{item['impressions']:<10,} "
        #           f"{item['clicks']:<8,} "
        #           f"{item['ctr']:<8.2f} "
        #           f"{item['spend']:<10.2f} "
        #           f"{item['conversions']:<8,} "
        #           f"{item['conversion_rate']:<8.2f} "
        #           f"{item['cost_per_conversion']:<12.2f}")
        for item in data:
            logger.info(item)

    @log_print
    def split_date_range(self, start_date, end_date, max_days=30):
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

    def run_full_report(self, start_date: str, end_date: str) -> List[Dict[Any, Any]]:
        """
        运行完整的数据报告流程

        Args:
            start_date (str): 开始日期 (YYYY-MM-DD)
            end_date (str): 结束日期 (YYYY-MM-DD)
        """
        logger.info("正在获取广告账户信息...")
        accounts = self.get_ad_accounts()

        if not accounts:
            logger.info("未找到任何广告账户")
            return []

        all_processed_data = []

        for account in accounts:
            account_id = account.get('account_id')
            account_name = account.get('name')
            currency = account.get('currency')

            # if account_id != '1270117708001197':
            #     continue

            logger.info(f"\n处理广告账户: {account_name} (ID: {account_id})")

            # 分段处理日期范围
            date_ranges = self.split_date_range(start_date, end_date, max_days=30)
            logger.info(f"日期范围 {start_date} 到 {end_date} 分为 {len(date_ranges)} 个时间段进行查询")

            # 对每个时间段进行查询
            for i, (range_start, range_end) in enumerate(date_ranges):
                logger.info(f"查询时间段 {i + 1}/{len(date_ranges)}: {range_start} 到 {range_end}")

                # 获取该账户下所有广告组的统计数据
                insights = self.get_all_adset_insights(account_id, range_start, range_end)

                processed_data = []
                if insights:
                    # processed_data = self.process_insights_data(insights)
                    for insight in insights:
                        # 提取转化数据
                        actions = insight.get('actions', [])
                        omni_app_install = 0
                        for action in actions:
                            if action.get('action_type') == 'omni_app_install':
                                omni_app_install = int(action.get('value', 0))

                        processed_item = {
                            'report_date': insight.get('date_start', '')
                            , 'media_platform': 'Facebook Ads'
                            , 'agent_name': insight.get('campaign_name', '').split("_")[0] if len(
                                insight.get('campaign_name', '').split("_")) > 1 else ''
                            , 'account_id': account_id
                            , 'account_name': account_name
                            , 'campaign_id': insight.get('campaign_id', '')
                            , 'campaign_name': insight.get('campaign_name', '')
                            , 'ad_group_id': insight.get('adset_id', '')
                            , 'ad_group_name': insight.get('adset_name', '')
                            , 'ad_id': -1
                            , 'ad_name': ''
                            , 'ad_status': ''
                            , 'book_cost': float(insight.get('spend', 0))
                            , 'currency': currency
                            , 'impression_cnt': int(insight.get('impressions', 0))
                            , 'click_cnt': int(insight.get('clicks', 0))
                            , 'landing_page_urls': ''
                            , 'ad_conversions_cnt': float(omni_app_install)
                            , 'report_type': 'ad_group'
                            , 'hive_load_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                            , 'country': insight.get('country', '')
                            , 'ds': end_date
                        }

                        processed_data.append(processed_item)

                    all_processed_data.extend(processed_data)
                    logger.info(f"  成功获取 {len(processed_data)} 条记录")
                else:
                    logger.info(f"  账户 {account_id} 下没有统计数据")

        # 打印汇总报告
        # if all_processed_data:
        #     # 按日期排序
        #     all_processed_data.sort(key=lambda x: x['report_date'])
        #     self.print_report(all_processed_data)
        #     logger.info(f"\n总计: {len(all_processed_data)} 条记录")
        #     ds = '1970-01-01' if sync_type == 'init' else exe_date
        #     save_to_hive(all_processed_data, ds)
        # else:
        #     logger.info("没有获取到任何数据")
        return all_processed_data

# 使用示例
if __name__ == "__main__":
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

    all_report_data = []

    # 配置参数
    ACCESS_TOKEN = "EAAceKLT2ZBNwBPSt7n1D4as1uIinGgQSHkDynhMZAJbPMF0y3y8gc21OdyCZBs2s6FK8c54HzpDlYrCae7kzZAc9O2xx5ZC9weEbb5LgKnHWlBYK4cZCGzjuq0JjEcHgKFYmT3copZCzLexcfT9wpFMQyyn6FxzlwHWx82JJPEUNQLv2I8ZCaQIInLTUwRjU8cD9cAZDZD"

    # 设置日期范围（最近7天）
    # end_date = datetime.now().strftime('%Y-%m-%d')
    # start_date = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')

    # end_date ='2025-08-27'
    # start_date = '2025-08-21'


    # 初始化分析器
    analyzer = MetaAdsAnalyzer(ACCESS_TOKEN)

    # 运行完整报告
    logger.info("开始获取Meta广告平台数据...")
    all_processed_data = analyzer.run_full_report(start_date, end_date)
    all_report_data.extend(all_processed_data)

    ACCESS_TOKEN_2 = "EAAceKLT2ZBNwBPYSVywte4OkfNvpZA5ZBrPePybppsIgUciSCSCV5HYCZCqUX5uC6oh2navlKoy7VNk9xZA05bo9tqbRyZBIRafEDxXRNnlztDbQ86kZCArqQlNwuQXOZBju5WQqZC8V7UxZC8Tj5wne1iKR6NPY2AfL6Q27FqmOQ4rIHPHO9wu0mZAzmMclvlVKQZDZD"

    # 初始化分析器
    analyzer_2 = MetaAdsAnalyzer(ACCESS_TOKEN_2)

    # 运行完整报告
    logger.info("开始获取Meta广告平台数据【第二个主体】...")
    all_processed_data_2 = analyzer_2.run_full_report(start_date, end_date)
    all_report_data.extend(all_processed_data_2)

    if all_report_data:
        # 按日期排序
        all_report_data.sort(key=lambda x: x['report_date'])
        analyzer_2.print_report(all_report_data)
        logger.info(f"\n总计: {len(all_report_data)} 条记录")
        ds = '1970-01-01' if sync_type == 'init' else exe_date
        save_to_hive(all_report_data, ds)
    else:
        logger.info("没有获取到任何数据")

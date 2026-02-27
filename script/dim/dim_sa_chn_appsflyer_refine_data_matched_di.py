import sys

import requests
import hashlib
import time
import uuid
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType
import logging
import concurrent.futures
from typing import List, Dict, Any
from datetime import datetime, timedelta
from functools import reduce
from pyspark.sql import DataFrame


# 获取最近7天的日期列表
def get_last_serval_days(current_date: str, days: int = 7):
    dates = []
    base_date = datetime.strptime(current_date, '%Y-%m-%d')
    for i in range(days):
        date = (base_date - timedelta(days=i)).strftime('%Y-%m-%d')
        dates.append(date)
    return dates

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


# 原始表结构
source_table_schema = StructType([
    StructField("init_date", StringType(), True),
    StructField("provider", IntegerType(), True),
    StructField("ad_partner", StringType(), True),
    StructField("ad_campaign_id", StringType(), True),
    StructField("ad_agency", StringType(), True),
    StructField("network_account_id", StringType(), True)
])

# 新表结构（比原表多channel_id字段）
target_table_schema = StructType([
    StructField("init_date", StringType(), True),
    StructField("provider", IntegerType(), True),
    StructField("ad_partner", StringType(), True),
    StructField("ad_campaign_id", StringType(), True),
    StructField("ad_agency", StringType(), True),
    StructField("network_account_id", StringType(), True),
    StructField("channel_id", StringType(), True)
])

class ChannelMatcher:
    """
    渠道匹配器，用于调用API获取渠道ID
    """

    def __init__(self, client_key: int, sign_secret: str, api_url: str):
        self.client_key = client_key
        self.sign_secret = sign_secret
        self.api_url = api_url
        self.session = requests.Session()

    def generate_sign(self, params: Dict[str, Any]) -> str:
        """
        生成签名
        根据签名算法要求：
        1. 其他请求参数（除client_key外）按键值升序排列并组合得到Str1
        2. Str2 = [client_key] + Str1 + [client_secret]
        3. sign = MD5(Str2)

        Args:
            params: 请求参数字典（不包含client_key和sign）

        Returns:
            签名字符串
        """
        try:
            # 1. 对参数按键排序并组合（排除client_key）
            sorted_params = sorted(params.items())
            str1 = ''.join([str(k) + str(v) for k, v in sorted_params])

            # 2. 拼接client_key和client_secret
            str2 = f"client_key{self.client_key}{str1}client_secret{self.sign_secret}"

            # 3. 生成MD5签名
            sign = hashlib.md5(str2.encode('utf-8')).hexdigest()
            # logger.info(f"生成签名: {sign}")

            return sign
        except Exception as e:
            logger.error(f"生成签名失败: {e}")
            raise

    def match_channel(self, record: Dict[str, Any]) -> Dict[str, Any]:
        """
        调用API匹配渠道ID

        Args:
            record: Hive表中的一条记录

        Returns:
            包含channel_id的记录
        """
        try:
            # 生成请求参数
            sign_time = int(time.time() * 1000)
            # logger.info(f"生成请求时间戳: {sign_time}")

            # 准备请求数据
            data = {
                'sign_time': sign_time,
                'initDate': record.get('init_date', ''),
                'adPartner': record.get('ad_partner', '') or 'none',
                'adAgency': record.get('ad_agency', '') or '',
                'adCampaignId': record.get('ad_campaign_id', '') or '',
                'adAccountId': record.get('network_account_id', '') or ''
            }

            # 生成签名
            sign = self.generate_sign(data)

            # 添加client_key和sign到请求数据
            data['client_key'] = self.client_key
            data['sign'] = sign


            # 设置请求头
            headers = {
                'Content-Type': 'application/x-www-form-urlencoded;charset=UTF-8',
                'lang': 'en_US',
                'reqId': str(uuid.uuid4()).replace('-', '')
            }

            # 发送请求
            response = self.session.post(
                self.api_url,
                data=data,
                headers=headers,
                timeout=30
            )

            response.raise_for_status()
            result = response.json()

            # 解析响应
            if result.get('success', False) and result.get('code') == '00000000':
                channel_id = result.get('result', {}).get('channelId', 1110616)
            else:
                logger.warning(f"API返回失败: {result.get('msg', 'Unknown error')}")
                channel_id = 1110616  # 未匹配成功返回默认值

            # 构造返回记录
            new_record = record.copy()
            new_record['channel_id'] = channel_id

            logger.info(f"成功匹配记录: ad_agency: {record.get('ad_agency', '')}, ad_campaign_id: {record.get('ad_campaign_id', '')}, network_account_id: {record.get('network_account_id', '')} -> channel_id: {channel_id}")
            return new_record

        except Exception as e:
            logger.error(f"匹配渠道ID失败: {e}")
            # 发生异常时返回默认channel_id
            new_record = record.copy()
            new_record['channel_id'] = 1110616
            return new_record

def read_hive_data(spark: SparkSession, table_name: str, ds: str) -> List[Dict[str, Any]]:
    """
    从Hive表读取数据

    Args:
        spark: SparkSession实例
        table_name: 表名

    Returns:
        数据列表
    """
    try:
        df = spark.sql(f"SELECT init_date,provider,ad_partner,ad_campaign_id,ad_agency,network_account_id FROM {table_name} where ds ='{ds}' ")
        # 转换为字典列表
        records = [row.asDict() for row in df.collect()]
        logger.info(f"从表 {table_name} 分区 {ds} 读取到 {len(records)} 条记录")
        return records
    except Exception as e:
        logger.error(f"读取Hive表失败: {e}")
        return []

def process_records_parallel(records: List[Dict[str, Any]], matcher: ChannelMatcher,
                             max_workers: int = 10) -> List[Dict[str, Any]]:
    """
    并行处理记录

    Args:
        records: 记录列表
        matcher: 渠道匹配器
        max_workers: 最大并发数

    Returns:
        处理后的记录列表
    """
    processed_records = []

    # 使用线程池并行处理
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        # 提交所有任务
        future_to_record = {
            executor.submit(matcher.match_channel, record): record
            for record in records
        }

        # 收集结果
        for future in concurrent.futures.as_completed(future_to_record):
            try:
                result = future.result()
                processed_records.append(result)
                if len(processed_records) % 100 == 0:
                    logger.info(f"已处理 {len(processed_records)} 条记录")
            except Exception as e:
                logger.error(f"处理记录时发生异常: {e}")
                # 添加原始记录并设置默认channel_id
                original_record = future_to_record[future]
                original_record['channel_id'] = 1110616
                processed_records.append(original_record)

    logger.info(f"总共处理了 {len(processed_records)} 条记录")
    return processed_records

def write_to_hive(spark: SparkSession, records: List[Dict[str, Any]], table_name: str, date_list: List[str]):
    """
    将数据写入Hive表

    Args:
        spark: SparkSession实例
        records: 要写入的记录
        table_name: 目标表名
        date_list: 分区日期列表
    """
    try:
        dataframes = []

        # 为每个日期创建一个DataFrame
        for date in date_list:
            df_with_date = spark.createDataFrame(records, schema=target_table_schema) \
                .withColumn("created_by", lit("system")) \
                .withColumn("updated_by", lit("system")) \
                .withColumn("created_time", current_timestamp()) \
                .withColumn("updated_time", current_timestamp()) \
                .withColumn("ds", lit(date))
            dataframes.append(df_with_date)

        # 合并所有DataFrame
        if dataframes:
            final_df = reduce(DataFrame.unionByName, dataframes)

            # 写入Hive表
            spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
            final_df.write.mode("overwrite").insertInto(table_name)

            logger.info(f"成功写入 {len(records) * len(date_list)} 条记录到表 {table_name} 的 {len(date_list)} 个分区")

    except Exception as e:
        logger.error(f"写入Hive表失败: {e}")

def main():
    """
    主函数
    """
    global exe_date,reload_days
    exe_date = sys.argv[1]
    CLIENT_KEY = str(sys.argv[2])
    SIGN_SECRET = str(sys.argv[3])
    API_HOST = str(sys.argv[4])
    reload_days = int(sys.argv[5]) if len(sys.argv) > 5 else 7
    logger.info(f"exe_date:{exe_date}, CLIENT_KEY:{CLIENT_KEY}, SIGN_SECRET:{SIGN_SECRET}, API_HOST:{API_HOST}, reload_days:{reload_days}")
    try:
        # 初始化Spark Session
        spark = SparkSession.builder \
            .appName("ChannelMatcher") \
            .enableHiveSupport() \
            .getOrCreate()

        # 读取源数据
        source_table = "sahm_dim.dim_sa_chn_appsflyer_refine_data_di"
        records = read_hive_data(spark, source_table, exe_date)

        if not records:
            logger.warning("没有读取到任何数据")
            return

        # 初始化渠道匹配器
        API_URL = API_HOST + "/open/xshare/channel-ad-match"
        matcher = ChannelMatcher(CLIENT_KEY, SIGN_SECRET, API_URL)

        # 并行处理记录
        logger.info("开始并行处理记录...")
        processed_records = process_records_parallel(records, matcher, max_workers=10)

        # processed_records = []
        # for record in records:
        #     processed_record = record.copy()
        #     processed_record['channel_id'] = '000000'
        #     processed_records.append(processed_record)

        # 写入目标表
        logger.info(f"查询写入分区{exe_date}")
        target_table = "sahm_dim.dim_sa_chn_appsflyer_refine_data_matched_di"  # 新表名
        date_list = get_last_serval_days(exe_date, reload_days)
        logger.info(f"date_list:{date_list}")
        write_to_hive(spark, processed_records, target_table, date_list)

        logger.info("处理完成")

    except Exception as e:
        logger.error(f"主程序执行失败: {e}")
    finally:
        if 'spark' in locals():
            spark.stop()

if __name__ == "__main__":
    main()

    # CLIENT_KEY = 10011
    # SIGN_SECRET = 'cw2zTgTbZWCkn5VJtomJZ3LoZVQ2qKU9'
    # API_URL = 'https://open-feature.sahmcapital.com/open/xshare/channel-ad-match'
    # matcher = ChannelMatcher(CLIENT_KEY, SIGN_SECRET, API_URL)
    # record = matcher.match_channel({'init_date': '2023-07-01',
    #                                 'ad_partner': 'secuhud2_int',
    #                                 'ad_agency': 'yeahagency',
    #                                 'ad_campaign_id': '1407852246',
    #                                 'network_account_id': ''})
    # print(record)


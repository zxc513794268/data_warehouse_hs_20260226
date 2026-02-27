import sys
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType, DoubleType, IntegerType,BooleanType

import requests
import json
from dataclasses import dataclass
from typing import List


# feature: https://hsstmc.ksa.feature.hszq8.com
# uat: https://hsstmc-ksabss-uat.hszq8.com
# prod: https://bss-hsstmc-api.alsahm.com.sa

API_DOMAIN = "https://bss-hsstmc-api.alsahm.com.sa"
API_URL = API_DOMAIN + "/tradingCalendar/queryTradingCalendar"
# // 1.沙特交易通用日历(股票，债券等)
# SAU_TRADING_CALENDAR(1, "Saudi Trading Calendar"),
# // 2.美国交易通用日历(股票，期权)
# US_TRADING_CALENDAR(2, "U.S. Trading Calendar"),
# // 3.沙特基金日历
# SAU_FUND_CALENDAR(3, "Saudi Fund Calendar"),
TRADING_CALENDAR_TYPE = [1,2,3]

global exe_date
# 定义表结构
hive_table_schema = StructType([
    StructField("natural_date", IntegerType(), False),
    StructField("trading_calendar_type", IntegerType(), False),
    StructField("trading_day", BooleanType(), False),
    StructField("early_close_day", BooleanType(), False),
    StructField("settlement_day", BooleanType(), False),
    StructField("cleared", BooleanType(), True),
    StructField("ds", StringType(), False)
])


def save_to_hive(report_data,ds):
    spark = SparkSession.builder.appName(f"ods_ksa_orionbroker_trading_calendar_date_api_df_{ds}").enableHiveSupport().getOrCreate()
    # 创建 DataFrame
    # 将report_data的ds列内容设置为ds
    for d in report_data:
        # d['ds'] = ds
        d.ds = ds

    df = spark.createDataFrame(report_data, schema=hive_table_schema)
    df.show()
    # 先删除分区数据
    hive_table_name = "sahm_ods.ods_ksa_orionbroker_trading_calendar_date_api_df"
    # 将数据写入已有的Hive 表
    spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
    df.write.mode("overwrite").insertInto(hive_table_name)

# 定义交易日数据类
@dataclass
class MonthCalendar:
    """
        表示某一日历月份中每一天的交易状态信息。

        属性:
            natural_date (int): 日期，格式为 "YYYYMMDD"。
            trading_calendar_type (int): 日历类型。
            trading_day (bool): 是否为交易日。
            early_close_day (bool): 是否半日市。
            settlement_day (bool): 是否交收日。
            cleared (bool): 是否已清算完成。
        """
    natural_date: int
    trading_calendar_type: int
    trading_day: bool
    early_close_day: bool
    settlement_day: bool
    cleared: bool
    ds: str = None

def get_calendar_by_month(trading_calendar_type: int,year: int, month: int) -> List[MonthCalendar]:
    """
    根据年份和月份获取交易日历数据
    :param trading_calendar_type: 日历类型
    :param year: 年份
    :param month: 月份
    :return: 当月的交易日历列表
    """

    # 构建请求URL
    url = f"{API_URL}"

    # 设置请求头
    headers = {
        "Content-Type": "application/json"
    }

    # 构造POST请求体
    payload = {
        "tradingCalendarType": trading_calendar_type,
        "year": year,
        "month": month
    }

    try:
        # 发送POST请求
        response = requests.post(url, json=payload, headers=headers)

        # 检查响应状态码
        if response.status_code == 200:
            # 解析JSON响应
            data = response.json()

            # 检查响应是否成功
            if data.get("success"):
                # 解析交易日数据并转换为类对象
                month_calendars = []
                for item in data.get("model", []):
                    month_calendar = MonthCalendar(
                        natural_date = item.get("date"),
                        trading_calendar_type = trading_calendar_type,
                        trading_day = item.get("tradingDay", False),
                        early_close_day = item.get("earlyCloseDay", False),
                        settlement_day = item.get("settlementDay", False),
                        cleared = item.get("cleared", False)
                    )
                    month_calendars.append(month_calendar)
                return month_calendars
            else:
                print(f"Error: {data.get('errorList')}")
                return []
        else:
            print(f"Request failed with status code: {response.status_code}")
            return []
    except Exception as e:
        print(f"An error occurred: {str(e)}")
        return []

def main():
    exe_date = sys.argv[1]
    # exe_date = '2025-07-13'
    # 将字符串转为 datetime 对象
    exe_datetime = datetime.strptime(exe_date, "%Y-%m-%d")
    # 设置起始日期
    # start_date = datetime.strptime("2025-01-01", "%Y-%m-%d")
    # 设置起始日期为传入日期当月的第一天
    start_date = datetime(year=exe_datetime.year, month=exe_datetime.month, day=1)
    # 设置结束日期为 exe_date 所在月的下个月第一天
    # if exe_datetime.month == 12:
    #     end_date = datetime(year=exe_datetime.year + 1, month=1, day=1)
    # else:
    #     end_date = datetime(year=exe_datetime.year, month=exe_datetime.month + 1, day=1)
    end_date = datetime(year=exe_datetime.year + 1, month=exe_datetime.month, day=1)

    current_date = start_date

    all_calendar = []

    # 按月循环，直到到达结束日期
    while current_date <= end_date:
        year = current_date.year
        month = current_date.month

        print(f"Processing Year: {year}, Month: {month}")

        # 调用函数获取该月的数据
        for trading_calendar_type in TRADING_CALENDAR_TYPE:
            print(f"Processing Calendar Type: {trading_calendar_type}")
            month_calendar = get_calendar_by_month(trading_calendar_type, year, month)
            for item in month_calendar:
                print(item)
            all_calendar.extend(month_calendar)

        # 移动到下一个月
        if current_date.month == 12:
            current_date = current_date.replace(year=current_date.year + 1, month=1)
        else:
            current_date = current_date.replace(month=current_date.month + 1)

    # 保存数据到hive
    save_to_hive(all_calendar, exe_date)

if __name__ == "__main__":
    main()

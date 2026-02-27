from pyspark.sql import SparkSession
import requests
import datetime
import sys
import os
from dataclasses import dataclass
from typing import Dict, List, Optional
import logging
from pathlib import Path
import json
from functools import wraps
import time

# 配置日志
LOG_FORMAT = "%(asctime)s | %(threadName)s | %(filename)s[line:%(lineno)d funcName:%(funcName)s] | %(levelname)s: %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)
# 环境判断
is_windows = sys.platform == 'win32'


# 配置类
@dataclass
class Config:
    """配置类"""
    # API配置
    API_TOKEN = 'eyJhbGciOiJBMjU2S1ciLCJjdHkiOiJKV1QiLCJlbmMiOiJBMjU2R0NNIiwidHlwIjoiSldUIiwiemlwIjoiREVGIn0.6YDdA1ktEwEDjtS7osh8RMgTnNIcTE7u77Xw5B2ja-yx8st7Bdq31w.-Xj2hrrvBL6d4QMU.ju1rkOw4Ch_SMKe3dOMwi5vxdzDfz_DqBCnjMtnzOt5YXEkJ9sOE2g8dp089D_Zyzecy2f4Pa6zK6XJRSQqjk0WFOtZZcRxZAfw8CeJIeTEj81Wj0MbpoVo8mJTXf2jJ10cnSSbpLUGElUhf3SfmUgOjUqKDj5T0qytD9qi3tpu6yPjhih-y5IBYfXAKMcqNnPKitaXprVou9sYfDvtA7XCxrksC8wsRR7F71-SOcq2Pw82M6sEKvXKq8slahw1bjFI8T1oUUsy6Hk08TBlfZzsmDKOWq8nXSJTjXMOakuwnG4DjBHO0h63Vp3OXzlxItnXw4I1zuhi_azyli52lE8Gr-FL1RZP3l04NGlF4vj6A_KZy8HpNLUTYUwjYT_tUcoaMWtQIZBvJQ2YWwvkiNNV8eUDnhSp9vgnm0R9UbfM_kpv6JGP1k5WyrBT5idRI4gIWHkWpZnER4aUXdEmNHJo-k9QmXBRR5yTGA1vCTZ8ZbAuzAfB7oDo1_W98ppzGzG7KPvUPNxEYAEs_hgxH9Sh4wg.q4DzWl6h-GnIoVOBl3Xnew'
    API_BASE_URL = 'https://hq1.appsflyer.com/api/raw-data/export/app'
    API_VERSION = 'v5'
    TIMEZONE = 'Asia/Riyadh'
    MAX_ROWS = 1000000

    # 应用ID配置
    APP_IDS = {
        'feature': {'ios': 'id1627221413', 'android': 'com.vcfc.alsahm'},
        'uat': {'ios': 'id1627221413', 'android': 'com.vcfc.alsahm'},
        'prod': {'ios': 'id1630074503', 'android': 'com.vcfc.alsahm'}
    }

    # 数据目录配置
    DATA_DIR = '/tmp/appsflyer/data'

    # 事件类型配置
    EVENT_TYPES = {
        'non_organic': {
            'hive_table': 'sahm_ods.ods_ksa_appsflyer_in_app_events_report_di',
            'event_types': ['installs_report', 'in_app_events_report', 'installs-retarget', 'in-app-events-retarget'],
            'additional_fields': 'blocked_reason_rule,store_reinstall,impressions,contributor3_match_type,custom_dimension,conversion_type,gp_click_time,match_type,mediation_network,oaid,deeplink_url,blocked_reason,blocked_sub_reason,gp_broadcast_referrer,gp_install_begin,campaign_type,custom_data,rejected_reason,device_download_time,keyword_match_type,contributor1_match_type,contributor2_match_type,device_model,monetization_network,segment,is_lat,gp_referrer,blocked_reason_value,store_product_page,device_category,app_type,rejected_reason_value,ad_unit,keyword_id,placement,network_account_id,install_app_store,amazon_aid,att,engagement_type,gdpr_applies,ad_user_data_enabled,ad_personalization_enabled'
        },
        'protect360_install': {
            'hive_table': 'sahm_ods.ods_ksa_appsflyer_protect360_install_di',
            'event_types': ['detection'],
            'additional_fields': 'contributor3_match_type,detection_date,gp_click_time,match_type,gp_broadcast_referrer,gp_install_begin,custom_data,fraud_reason,rejected_reason,device_download_time,keyword_match_type,contributor1_match_type,contributor2_match_type,device_model,fraud_reasons,fraud_sub_reason,gp_referrer,install_time_tz,device_category,rejected_reason_value,network_account_id,install_app_store,amazon_aid,att,engagement_type,blocked_reason_value'
        },
        'protect360_inapp': {
            'hive_table': 'sahm_ods.ods_ksa_appsflyer_protect360_in_app_events_di',
            'event_types': ['fraud-post-inapps'],
            'additional_fields': 'store_reinstall,impressions,contributor3_match_type,detection_date,gp_click_time,match_type,mediation_network,oaid,deeplink_url,gp_broadcast_referrer,gp_install_begin,custom_data,fraud_reason,rejected_reason,device_download_time,keyword_match_type,contributor1_match_type,contributor2_match_type,device_model,monetization_network,segment,is_lat,fraud_reasons,fraud_sub_reason,gp_referrer,device_category,event_time_tz,rejected_reason_value,ad_unit,keyword_id,placement,network_account_id,install_app_store,amazon_aid,att'
        }
    }


@dataclass
class AppsFlyerParams:
    """参数类"""
    curr_env: str
    from_date: str
    to_date: str
    biz_date: str
    sync_type: str
    data_type: str
    additional_fields_dict: Dict[str, any]


class AppsFlyerClient:
    """AppsFlyer API客户端"""

    def __init__(self, config: Config):
        self.config = config
        self.headers = {
            "accept": "text/csv",
            "authorization": f"Bearer {config.API_TOKEN}"
        }

    def pull_data(self, app_id: str, event_type: str, from_date: str, to_date: str, data_type: str,
                  additional_fields: str) -> tuple:
        """拉取数据"""
        params = {
            'from': from_date,
            'to': to_date,
            'timezone': self.config.TIMEZONE,
            'maximum_rows': self.config.MAX_ROWS
        }

        request_url = f'{self.config.API_BASE_URL}/{app_id}/{event_type}/{self.config.API_VERSION}?additional_fields={additional_fields}'
        logger.info(f'请求URL: {request_url}')
        logger.info(f'请求参数: {params}')

        response = requests.get(request_url, headers=self.headers, params=params)

        if response.status_code != 200:
            error_msg = f'请求失败: {response.status_code} - {response.text}'
            logger.error(error_msg)
            raise Exception(error_msg)

        return self._download_csv(response.text, app_id, event_type, from_date, to_date, data_type)

    def _download_csv(self, data: str, app_id: str, event_type: str, from_date: str, to_date: str,
                      data_type: str) -> tuple:
        """保存数据到文件"""
        data_dir = Path(self.config.DATA_DIR) / f'{from_date}_to_{to_date}' / f'{data_type}'
        data_dir.mkdir(parents=True, exist_ok=True)

        file_path = data_dir / f'af_{app_id}_{event_type}_{from_date}_{to_date}.csv'
        logger.info(f'保存文件: {file_path}')

        with open(file_path, 'w', newline='', encoding="utf-8") as f:
            f.write(data)

        return str(data_dir), str(file_path)

    def minus_n_days(self,date_str,n:int):
        return (datetime.datetime.strptime(date_str, '%Y-%m-%d') - datetime.timedelta(days=n)).strftime('%Y-%m-%d')

class DataLoader:
    """数据加载器"""

    def __init__(self, config: Config):
        self.config = config
        self.client = AppsFlyerClient(config)

    def process_data(self, params: AppsFlyerParams):
        """处理数据"""
        android_app_id = self.config.APP_IDS[params.curr_env]['android']
        apple_app_id = self.config.APP_IDS[params.curr_env]['ios']

        for event_type in params.additional_fields_dict['event_types']:
            # 下载苹果数据
            logger.info(f'开始下载苹果{event_type}数据')
            data_dir, _ = self.client.pull_data(
                apple_app_id,
                event_type,
                params.from_date,
                params.to_date,
                params.data_type,
                params.additional_fields_dict['additional_fields']
            )
            logger.info(f'下载苹果{event_type}数据完成')

            # 生产环境下载安卓数据
            if params.curr_env == 'prod':
                logger.info(f'开始下载安卓{event_type}数据')
                data_dir, _ = self.client.pull_data(
                    android_app_id,
                    event_type,
                    params.from_date,
                    params.to_date,
                    params.data_type,
                    params.additional_fields_dict['additional_fields']
                )
                logger.info(f'下载安卓{event_type}数据完成')

        # 加载数据到Hive
        if not is_windows:
            self.load_to_hive(data_dir, params.biz_date, params.additional_fields_dict['hive_table'], params.sync_type)

    def load_to_hive(self, data_dir: str, biz_date: str, hive_table: str, sync_type: str):
        """加载数据到Hive"""
        logger.info(f'开始写入hive表{hive_table}')

        if sync_type == 'init':
            biz_date = '1970-01-01'

        hive_cmd = f''' hive -e "LOAD DATA LOCAL INPATH '{data_dir}/*' OVERWRITE INTO TABLE {hive_table} PARTITION (ds='{biz_date}')" '''
        logger.info(f"Hive命令: {hive_cmd}")

        if os.system(hive_cmd) != 0:
            raise Exception(f'写入hive表{hive_table}失败')

        logger.info(f'写入hive表{hive_table}成功')

    # 减7天


def main():
    # 参数处理
    if is_windows:
        biz_date = '2023-11-15'
        curr_env = 'feature'
        sync_type = 'inc'
    else:
        biz_date = str(sys.argv[1])
        curr_env = str(sys.argv[2])
        sync_type = str(sys.argv[3])
        spark = SparkSession.builder.appName(
            "ods_ksa_appsflyer_in_app_events_report_di").enableHiveSupport().getOrCreate()

    # 日期处理
    from_date = biz_date
    to_date = biz_date
    if sync_type == 'init':
        from_date = (datetime.datetime.strptime(biz_date, '%Y-%m-%d') - datetime.timedelta(days=30)).strftime(
            '%Y-%m-%d')

    logger.info(
        f'参数: biz_date={biz_date}, from_date={from_date}, to_date={to_date}, curr_env={curr_env}, sync_type={sync_type}')

    # 创建数据加载器
    loader = DataLoader(Config())

    # 处理每种类型的数据
    for data_type in ['non_organic', 'protect360_install', 'protect360_inapp']:
        # 360的只跑T-8天的数据
        if data_type in ['protect360_install', 'protect360_inapp']:
            from_date_360 = loader.client.minus_n_days(from_date,7)
            to_date_360 = loader.client.minus_n_days(to_date,7)
            logger.info(f'360的只跑T-8天的数据: biz_date={biz_date}, from_date={from_date_360}, to_date={to_date_360}')

            params = AppsFlyerParams(
                curr_env=curr_env,
                from_date=from_date_360,
                to_date=to_date_360,
                biz_date=biz_date,
                sync_type=sync_type,
                data_type=data_type,
                additional_fields_dict=Config.EVENT_TYPES[data_type]
            )
        else:
            params = AppsFlyerParams(
                curr_env=curr_env,
                from_date=from_date,
                to_date=to_date,
                biz_date=biz_date,
                sync_type=sync_type,
                data_type=data_type,
                additional_fields_dict=Config.EVENT_TYPES[data_type]
            )
        loader.process_data(params)





if __name__ == '__main__':
    main()

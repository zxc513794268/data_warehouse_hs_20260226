#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : ads_sa_app_cross_trade_data_di.sh
# 程序版本 : V1.00
# 功能描述 : 沙特39号交叉盘报表
# 执行频率 : 每天
# 参数描述 : 日期 YYYY-MM—DD
# 变更日志 :
#**************************************************************************************************


EXECUTION_DATE=$1
CLUSTER="$2"
hive_db="sahm_ads"
hive_table="ads_sa_bss_report_cross_trade_data_di"
#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
args=${EXECUTION_DATE}
source ${airflow_home}/template/spark/spark.sh



sparkJob
#hiveSQL
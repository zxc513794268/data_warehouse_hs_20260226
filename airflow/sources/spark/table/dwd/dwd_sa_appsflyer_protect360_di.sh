#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : dwd_sa_appsflyer_protect360_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_dwd层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# 依赖表      : ods_ksa_appsflyer_protect360_in_app_events_di
             # ods_ksa_appsflyer_protect360_install_di
# @Author    :  
# @Time      : 20250519
# 变更日志    :  
#**************************************************************************************************
EXECUTION_DATE=$1
CLUSTER="$2"
sync_type="$3"
hive_db="sahm_dwd"
hive_table="dwd_sa_appsflyer_protect360_di"
#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""

source ${airflow_home}/template/spark/spark.sh
kwargs="execution_date=${EXECUTION_DATE},sync_type=${sync_type}"

# 执行sparkJob或者sparkSQL
sparkJobSQL
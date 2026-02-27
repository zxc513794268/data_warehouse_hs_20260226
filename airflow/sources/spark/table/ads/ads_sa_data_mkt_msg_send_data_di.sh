#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_mkt_msg_send_data_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :  
# @Time      : 2025-03-05 16:25:13
# 变更日志    :  
#**************************************************************************************************
# EXECUTION_DATE  执行日期
# CLUSTER         运行环境  feature && feature && prod
# queue           提交队列 oneline/default
# deploy_mode      
# driver_memory      
# executor_memory         
# executor_cores       
# max_executors 
# min_executors
# check_sql   规则检查SQL
# rule        规则条件
source ${airflow_home}/template/spark/spark.sh

EXECUTION_DATE=$1
CLUSTER="$2"
hive_db="sahm_ads"
hive_table="ads_sa_data_mkt_msg_send_data_di"

#=============================================================================================================

#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""

#================================================================================================================

# 特殊参数处理
kwargw="exec_date=${EXECUTION_DATE}"

#================================================================================================================

# 执行任务
checkS3PathJob
sparkJobSQL

#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : dim_sa_chn_appsflyer_refine_data_matched_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    : lin.geng
# @Time      : 2025-09-29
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

source ${airflow_home}/conf/variable.sh


EXECUTION_DATE=$1
CLUSTER="$2"
CHANNEL_CLIENT_KEY="$CHANNEL_CLIENT_KEY"
CHANNEL_SIGN_SECRET="$CHANNEL_SIGN_SECRET"
CHANNEL_API_HOST="$CHANNEL_API_HOST"
RELOAD_DAYS=${3:-7}


hive_db="sahm_ads"
hive_table="dim_sa_chn_appsflyer_refine_data_matched_di"


#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode="client"
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
args="${EXECUTION_DATE} ${CHANNEL_CLIENT_KEY} ${CHANNEL_SIGN_SECRET} ${CHANNEL_API_HOST} ${RELOAD_DAYS}"
source ${airflow_home}/template/spark/spark.sh


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"





sparkJob
#monitorJob
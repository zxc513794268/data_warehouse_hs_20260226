#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ods_sa_ad_report_daily_facebook_di.sh
# 程序版本    : V1.00
# 功能描述    : 拉取facebook广告投放日报数据
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :
# @Time      : 20250903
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


EXECUTION_DATE=$1
CLUSTER="$2"
if [ -z "$3" ]; then
    sync_type="inc"
else
    sync_type="$3"
fi
start_report_date="$4"
hive_db="sahm_ods"
hive_table="ods_sa_ad_report_daily_facebook_di"


#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode="client"
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
source ${airflow_home}/template/spark/spark.sh
args="${EXECUTION_DATE} ${sync_type} ${start_report_date}"


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"
spark_conf="  --conf spark.yarn.dist.archives=${sahm_ad_venv_path}#python38 --conf spark.pyspark.driver.python=/usr/bin/python3.8 --conf spark.pyspark.python=./python38/sahm_ad_venv/bin/python3.8 "

sparkJob
#monitorJob
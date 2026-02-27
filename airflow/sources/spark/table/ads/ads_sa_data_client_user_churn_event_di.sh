#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_client_user_churn_event_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :
# @Time      : 2025-11.17 17:54:00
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
end_date=$3
start_date="${EXECUTION_DATE}"
hive_db="sahm_ads"
hive_table="ads_sa_data_client_user_churn_event_di"

if [ -z "${end_date}" ]; then
    end_date="${EXECUTION_DATE}"
fi

# 开始、结束日期大小校验
start_date_timestamp=$(date -d "${start_date}" +%s)
end_date_timestamp=$(date -d "${end_date}" +%s)
if [ "${start_date_timestamp}" -gt "${end_date_timestamp}" ]; then
    echo "start_date:${start_date} 大于 end_date:${end_date}"
    exit 1
fi


#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
args="${EXECUTION_DATE} ${end_date}"
source ${airflow_home}/template/spark/spark.sh


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"





sparkJob
#monitorJob
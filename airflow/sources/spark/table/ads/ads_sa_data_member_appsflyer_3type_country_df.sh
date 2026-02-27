#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_member_appsflyer_3type_country_df.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :
# @Time      : 2025-10-17 16:25:13.479853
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
end_date="$3"
start_date=$1


echo "开始日期:${start_date}"
hive_db="sahm_ads"
hive_table="ads_sa_data_member_appsflyer_3type_country_df"


#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores="4"
max_executors="4"
min_executors=""
args=${EXECUTION_DATE}
source ${airflow_home}/template/spark/spark.sh


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

#新增自定义参数需要用kwargs赋值
kwargs="rerun_days=${rerun_days}"


sparkJobSQL
#monitorJob

#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_client_income_data_member_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    : louzhu
# @Time      : 20240317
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
# 如果end_date为空，则默认为EXECUTION_DATE
if [ -z "$end_date" ]; then
  end_date=$1
fi
hive_db="sahm_ads"
hive_table="ads_sa_data_client_income_data_member_di"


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
get_last_trade_date
echo "${EXECUTION_DATE}上一个沙股交易日：${last_trade_date}"
args=${last_trade_date}
start_date=${last_trade_date}

#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

sparkJobSQL
#monitorJob

#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_email_ops_trade_week_data_wi.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每周
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :  
# @Time      : 2023-07-25 16:25:13.444199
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
hive_db="sahm_ads"
hive_table="ads_sa_email_ops_trade_week_data_wi"

# 根据EXECUTION_DATE求出上周周一日期和周日日期
weekday=$(date -d ${EXECUTION_DATE} +%w)
if [ ${weekday} -eq 0 ]; then
    weekday=7
fi
start_date=$(date -d "${EXECUTION_DATE} - $((${weekday}+6)) days" +%Y-%m-%d)
end_date=$(date -d "${EXECUTION_DATE} - ${weekday} days" +%Y-%m-%d)

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
spark_conf="--conf spark.driver.maxResultSize=0 "
args=${EXECUTION_DATE}
source ${airflow_home}/template/spark/spark.sh


#================================================================================================================
#数据监控规则配置

sparkJobSQL
#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"






#monitorJob
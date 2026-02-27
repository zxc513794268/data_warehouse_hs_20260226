#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_appsflyer_in_app_events_report_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :  
# @Time      : 2023-04-04 16:25:13.439443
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

# end_date为空时，使用start_date
if [ -z "${end_date}" ]; then
    end_date=${start_date}
fi

echo "开始日期:${start_date}"
echo "结束日期:${end_date}"

hive_db="sahm_ads"
hive_table="ads_sa_appsflyer_in_app_events_report_di"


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


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"





sparkJobSQL
#monitorJob
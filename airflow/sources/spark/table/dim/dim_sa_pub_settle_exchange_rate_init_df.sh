#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : dim_sa_pub_settle_exchange_rate_df.sh
# 程序版本    : V1.00
# 功能描述    : dim层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    : louzhu 
# @Time      : 05/05/2023 18:01:12
# 变更日志    :  
#**************************************************************************************************

start_date=$1
CLUSTER="$2"
end_date="$3"
hive_db="sahm_dim"
hive_table="dim_sa_pub_settle_exchange_rate_init_df"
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





# EXECUTION_DATE  执行日期
# CLUSTER         运行环境  feature && uat && prod
# queue           提交队列 oneline/default
# deploy_mode      
# driver_memory      
# executor_memory         
# executor_cores       
# max_executors 
# min_executors
# check_sql   规则检查SQL
# rule        规则条件

#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

sparkJobSQL
#sparkJob
#monitorJob
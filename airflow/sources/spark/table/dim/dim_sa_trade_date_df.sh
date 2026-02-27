#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : dim_sa_trade_date_df.sh
# 程序版本    : V1.00
# 功能描述    : sahm_dim层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :  
# @Time      : 20250102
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
is_check_s3="$3"
hive_db="sahm_dim"
hive_table="dim_sa_trade_date_df"

if [ -z "${is_check_s3}" ]; then
    is_check_s3="1"
fi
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
args="is_check_s3=${is_check_s3},env=${CLUSTER},execution_date=${EXECUTION_DATE},aws_bucket_name=${aws_bucket_name},aws_access_key_id=${aws_access_key_id},aws_secret_access_key=${aws_secret_access_key},dest_bucket_path=${bucket_path}"


#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"
sparkJob
#monitorJob
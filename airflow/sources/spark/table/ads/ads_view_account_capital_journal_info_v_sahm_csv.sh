#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_view_account_capital_journal_info_sahm_csv.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :
# @Time      : 2023-05-11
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

start_date=$1
EXECUTION_DATE=$1
CLUSTER="$2"
end_date="$3"
hive_db="sahm_ads"
hive_table="ads_view_account_capital_journal_info_sahm_csv"

# 自定义变量
is_repair_partition=0
report_date=${EXECUTION_DATE//-/}
report_no=14
file_dir="/home/emr-user/ShareFile/edi2001V"
file_name="2001_${report_date}V.csv"
sql_date_condition="actual_increase_date_nodash"
edi2001V_ftp_dir="2001_Virtal"

#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode="client"
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""

args="hadoop_user=${hadoop_user},execution_date='${EXECUTION_DATE}',sr_host='${sr_host}',sr_port=${sr_port},sr_user='${sr_user}',sr_password='${sr_password}',sr_db_ods=${sr_db_ods},sr_db_dwd=${sr_db_dwd},edi_ftp_host=${edi_ftp_host},edi_ftp_username=${edi_ftp_username},edi_ftp_password=${edi_ftp_password},edi_ftp_dir=${edi2001V_ftp_dir},is_edi_upload=${is_edi_upload},report_date=${report_date},report_no=${report_no},file_dir=${file_dir},file_name=${file_name},sql_date_condition=${sql_date_condition}"
#================================================================================================================
#执行任务
sparkJob

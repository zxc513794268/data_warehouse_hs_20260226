#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : dwd_sas_var_us_hk_security_definition_extend_df.sh
# 程序版本    : V1.00
# 功能描述    : sahm_dwd层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# 依赖表      : sahm_ods.ods_ksa_hq_basedata_security_definition_extend_df
# @Author    :  
# @Time      : 2025-04-24 11:14:42.258767
# 变更日志    :  
#**************************************************************************************************
EXECUTION_DATE=$1
CLUSTER="$2"
sync_type="$3"
hive_db="sahm_dwd"
hive_table="dwd_sas_var_us_hk_security_definition_extend_df"
#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
spark_conf=""
source ${airflow_home}/template/spark/spark.sh
init_params
args="${EXECUTION_DATE} hq_basedata ${sync_type}"
db_var="hq_basedata"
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

#checkS3PathJob
# 执行sparkJob或者sparkSQL
sparkJob
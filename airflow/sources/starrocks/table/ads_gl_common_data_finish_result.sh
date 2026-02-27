#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_gl_common_data_finish_result.sh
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

EXECUTION_DATE=$1
CLUSTER="$2"
#=============================================================================================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""


source ${airflow_home}/template/starrocks/starrocks.sh
DT=${START_DATE}
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

sr_sql="insert into sahm_ads.ads_gl_common_data_finish_result select to_date(date_add('${EXECUTION_DATE}',1)) as execution_date ,'hs_portrait_load_data' as flag_name ,1 as flag_type ,1 as num ,1 as status ,now() as create_time ,now() as update_time;"
echo "sr_sql:${sr_sql}"
#================================================================================================================
#数据监控规则配置

#check_sql="select count(1) from vb_dwd.${hive_table}"
#rule=">0"

executeSql "${sr_sql}"
#monitorJob

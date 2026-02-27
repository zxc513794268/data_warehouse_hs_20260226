#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_member_appsflyer_only_install_df.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :
# @Time      : 2024-10-25 18:25:13.479853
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
rerun_days=$4

# 如果重跑天数没有赋值，则默认为6，业务逻辑中重跑近7天数据
if [ -z "$rerun_days" ]; then
    rerun_days=6
fi

# end_date为空时，使用start_date
if [ -z "${end_date}" ]; then
    end_date=${start_date}
    # start_date修改为减 重跑天数 天
    start_date=$(date -d "$end_date - $rerun_days days" +%Y-%m-%d)

fi
echo "开始日期:${start_date}"
echo "结束日期:${end_date}"
hive_db="sahm_ads"
hive_table="ads_sa_data_member_appsflyer_only_install_df"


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

spark_conf=" --conf spark.sql.hive.convertMetastoreParquet=false"
#新增自定义参数需要用kwargs赋值
kwargs="rerun_days=${rerun_days}"


sparkJobSQL
#monitorJob

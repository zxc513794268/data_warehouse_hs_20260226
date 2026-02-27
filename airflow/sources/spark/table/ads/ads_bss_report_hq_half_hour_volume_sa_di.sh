#!/bin/sh
# ====================================================================================
# 程序名称    : ads_bss_report_hq_half_hour_volume_sa_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    :
# EXECUTION_DATE  执行日期
# CLUSTER         运行环境  feature && uat && prod
# queue           提交队列 oneline/default
# deploy_mode     部署模式  client/cluster
# driver_memory   driver内存
# executor_memory executor内存
# executor_cores  executor核数
# max_executors   最大executor数
# min_executors   最小executor数
# @Author    :    louzhu.ouyang
# @Time      :    20250409
# 变更日志    :
# ====================================================================================

# ====================================获取输入参数-START================================
EXECUTION_DATE="$1"
CLUSTER="$2"
hive_db="sahm_ads"
hive_table="ads_bss_report_hq_half_hour_volume_sa_di"

start_date="${EXECUTION_DATE}"
end_date="$3"
# ====================================获取输入参数-END================================

# end_date为空时，默认为EXECUTION_DATE
if [ -z "${end_date}" ]; then
    end_date="${EXECUTION_DATE}"
fi

# ====================================参数校验-START==================================
if [ -z "${EXECUTION_DATE}" ]; then
    echo "请输入执行日期参数"
    exit 1
fi

if [ -z "${CLUSTER}" ]; then
    echo "请输入运行环境参数"
    exit 1
fi

if [ "${CLUSTER}" != "feature" ] && [ "${CLUSTER}" != "uat" ] && [ "${CLUSTER}" != "prod" ]; then
    echo "运行环境参数错误"
    exit 1
fi

# 开始、结束日期大小校验
start_date_timestamp=$(date -d "${start_date}" +%s)
end_date_timestamp=$(date -d "${end_date}" +%s)
if [ "${start_date_timestamp}" -gt "${end_date_timestamp}" ]; then
    echo "start_date:${start_date} 大于 end_date:${end_date}"
    exit 1
fi

# ====================================参数校验-END==================================

#=============================spark资源调度参数配置-START=================================
#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""
#=============================spark资源调度参数配置-END=================================

# 加载spark.sh
source ${airflow_home}/template/spark/spark.sh

#checkS3PathJob
sparkJobSQL
#monitorJob    
db_type="hive"
dataMonitorExec
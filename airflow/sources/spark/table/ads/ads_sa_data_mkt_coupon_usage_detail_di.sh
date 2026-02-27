#!/bin/sh
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_mkt_coupon_usage_detail_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    :  
# @Time      : 2025-07-25 16:25:13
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
source ${airflow_home}/conf/variable.sh

EXECUTION_DATE=$1
CLUSTER="$2"
end_date=$1
start_date=$(date -d "${EXECUTION_DATE} -30 day" +%Y-%m-%d)
hive_db="sahm_ads"
hive_table="ads_sa_data_mkt_coupon_usage_detail_di"

#=============================================================================================================

#spark资源调度参数配置<为空为默认参数配置>
queue=""
deploy_mode=""
driver_memory=""
executor_memory=""
executor_cores=""
max_executors=""
min_executors=""

#================================================================================================================

# 特殊参数处理
pre_biz_date_30d=""
get_pre_biz_date_30d() {
    local query="SELECT DATE_FORMAT(STR_TO_DATE(CAST(MAX(natural_date) AS CHAR), '%Y%m%d'), '%Y-%m-%d') AS  pre_biz_date_30d \
                 FROM orionbroker.trading_calendar_date \
                 WHERE natural_date < CAST(DATE_FORMAT(STR_TO_DATE('${start_date}', '%Y-%m-%d'), '%Y%m%d') AS UNSIGNED) \
                   AND trading_calendar_type in (1, 2) \
                   AND trading_day_type IN (1,2);"

    pre_biz_date_30d=$(mysql -h "${hostname_trade}" -u "${username_trade}" -p"${password_trade}" -Nse "$query")

    if [[ -z "$pre_biz_date_30d" ]]; then
        echo "Error: 无法获取30天前最早的营业日（执行日期：${EXECUTION_DATE}）!"
        exit 1
    fi

    echo "最近交易日: $pre_biz_date_30d"
}
get_pre_biz_date_30d
kwargs="exec_date=${EXECUTION_DATE},pre_biz_date_30d=${pre_biz_date_30d}"


#================================================================================================================

# 执行任务
sparkJobSQL

#!/bin/bash
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : ods_ksa_cif_customer_state_info_di.sh
# 程序版本 : V1.00
# Date    ： 2024-12-03 13:19:28.199058
# 功能描述 : ODS层调度脚本
# 执行命令 : sh ods_ksa_cif_customer_state_info_di.sh 执行日期  运行环境
# 责任人   : @Aluka
# 参数描述 :
# 变更日志 :
#**************************************************************************************************


# EXECUTION_DATE  执行日期
# CLUSTER         运行环境  feature && uat && prod
# PARTITION       分区信息  加载数据到HIVE中使用 默认是日期分区
# CONNECT_NAME    数据库连接信息  必填
# QUERY_FILE      查询的SQL文件路径
# HIVE_DB         HIVE同步库
# HIVE_NAME       HIVE同步表
# MAP_COLUMN_JAVA 转换字段
# batch_size     sqoop导入数据的批次大小
# SPLIT_BY        切分字段名
# TARGET_DIR      加载s3文件路径


EXECUTION_DATE=$1
CLUSTER="$2"
INIT="$3"
PARTITION="ds=$EXECUTION_DATE"
batch_size="10000"
SPLIT_BY="id"
TARGET_DIR=""
CONNECT_NAME="hs_cif_ro"
HIVE_DB="sahm_ods"
HIVE_NAME="ods_ksa_cif_customer_state_info_di"
source ${airflow_home}/template/sqoop/sqoop.sh


init_params
QUERY_FILE="${sqoop_sql_dir}/ods_ksa_cif_customer_state_info_di.sql"
MAP_COLUMN_JAVA="register_time=String,opened_time=String,sa_opened_time=String,us_opened_time=String,first_deposit_time=String,first_stock_deposit_time=String,created_time=String,updated_time=String"


sqoop_import

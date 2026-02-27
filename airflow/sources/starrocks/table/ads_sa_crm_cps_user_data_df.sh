#!/bin/bash
# -*- coding: utf-8 -*-

#同步ads_sa_crm_cps_user_data_di表最新日期的用户数据
#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_crm_cps_user_data_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_crm_cps_user_data_df"

# 导入startrocks列
QUERY_SQL="
select
member_id
,update_date
,hs_no
,init_date
,client_id
,name
,phone_number
,owner_status
,owner_close_date
,reg_date
,reg_time
,reg_attribution_channel
,open_date
,open_time
,open_attribution_channel
,open_status
,assets_in_date
,assets_in_time
,deposit_attribution_channel
,deposit_status
,first_trade_time
,first_sa_trade_time
,first_us_trade_time
,attribution_channel
,net_balance_total
,created_time
,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
where ds = (select max(ds) from ${HIVE_DB}.${HIVE_TBL})
"

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"



# 执行前置SQL
PRE_SQL="TRUNCATE TABLE ${SR_DB}.${SR_TBL}"



#执行加载
streamLoad

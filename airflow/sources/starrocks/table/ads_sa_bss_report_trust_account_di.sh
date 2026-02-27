#!/bin/bash
# -*- coding: utf-8 -*-







#执行日期
DT=$1
CLUSTER="$2"
date_pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
startDate=$DT
echo "导数开始日期:${1}"
if [ -z "$3"  ];then
  endDate=$1
  echo "导数结束日期:"$endDate
elif [[ ! $3 =~ $date_pattern ]] || [ "$1" \> "$3" ];then
  echo "第三个参数为结束日期,当前错误为${3}非日期格式(如2023-10-10)或小于开始日期${1},重新确认!!!!"
  exit 1
else
  endDate=$3
  echo "导数结束日期:${3}"
fi
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_bss_report_trust_account_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_bss_report_trust_account_di"

# 导入startrocks列
QUERY_SQL="
SELECT
  business_date
  ,account_owner_id
  ,fund_account
  ,english_name
  ,ae_code
  ,money_type
  ,account_type
  ,product
  ,org_flag
  ,client_type
  ,amount_segregated_pre
  ,available_balance_pre
  ,today_settlement
  ,net_balance_before_2001
  ,internal_transfer_in
  ,internal_transfer_out
  ,short_sell_im_t1
  ,received_cash_collateral
  ,change
  ,amount_segregated
  ,repayment_of_margin
  ,option_exercise_assignment
  ,pre_sell
  ,pre_buy_remaining
  ,t_sell
  ,t_buy_initial
  ,pre_2001
  ,created_by
  ,updated_by
  ,created_time
  ,updated_time
  ,is_us_settle_day
  ,is_sa_settle_day
  ,next_us_settle_day
  ,is_t1_set0
  ,last_business_date
  ,is_deleted_day
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds>='${startDate}' and ds<='${endDate}'
AND is_deleted_day=0
"

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"



# 执行前置SQL
PRE_SQL="delete from $SR_DB.$SR_TBL where business_date >= '${startDate}' and business_date<='${endDate}'"



#执行加载
get_processed_presql_postsql
streamLoad

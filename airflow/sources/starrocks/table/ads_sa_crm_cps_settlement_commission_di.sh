#!/bin/bash
# -*- coding: utf-8 -*-
#ads_sa_crm_cps_settlement_commission_di数据同步脚本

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

#根据日期判断并创建分区
#分区边界，左闭右开
#cday=`date -d "$DT" +%Y-01-01`
#nday=`date -d "$DT + 1 year" +%Y-01-01`
#pname=p`date -d "$DT" +%Y`

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_crm_cps_settlement_commission_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_crm_cps_settlement_commission_di"

# 导入startrocks列
QUERY_SQL="
SELECT
init_date
,member_id
,stock_type
,account_owner_id
,asset_account_id
,order_id
,combination_id
,sequence_no_list
,entrust_bs
,settle_time
,trade_date
,trade_time
,exchange_type
,money_type
,stock_code
,security_id
,stock_name
,settle_status
,trade_amount
,trade_net_amount
,trade_quantity
,settle_quantity
,settle_type
,commission_rate
,commission
,commission_exchange
,exchange_rate
,fare1
,fare2
,fare3
,fare4
,fare5
,fare6
,fare7
,fare8
,fare9
,farex
,farey
,created_by
,updated_by
,created_time
,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds>='${startDate}' and ds<='${endDate}'
and member_id is not null
and stock_type in (262144,32,512,8192)
"

# 判断导入表是否存在
checkTable


# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"

# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL}  where init_date>='${startDate}' and init_date<='${endDate}'"



#执行加载
streamLoad

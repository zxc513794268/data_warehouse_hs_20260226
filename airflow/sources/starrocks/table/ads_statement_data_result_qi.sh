#!/bin/bash
# -*- coding: utf-8 -*-

#需要传入两个参数,起始日期、环境变量

CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

DT=$1
EXECUTION_DATE=$DT
#调用函数获取SA上一个交易日
#get_last_trade_date
#beginDate=${last_trade_date}

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_account_base_info_qi"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"


# 导入startrocks表名
SR_TBL="ads_statement_data_result"

# 查询hive表的SQL
QUERY_SQL="
SELECT
 ds                                                           AS init_date
,statement_date
,statement_type
,1                                                            AS statement_finish
,1                                                            AS is_statement_date
,COUNT(capital_account)                                       AS statement_count
,COUNT(case WHEN statement_send = 1 THEN client_id  end)      AS send_count
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds = '${EXECUTION_DATE}'
AND member_id is not null
GROUP BY  ds,statement_date,statement_type
"
#分区边界，左闭右开
cday=`date -d "$DT" +%Y-%m-%d`
nday=`date -d "$DT + 1 day" +%Y-%m-%d`
pname=p`date -d "$DT" +%Y%m%d`
#创建分区SQL
par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'false');ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'true');"

#执行数据导入前，执行对应时间分区创建SQL
echo "创建分区sql:${par_SQL}"
executeSql "${par_SQL}"
# ads_statement_data_result为主键表覆写,不需要删除数据
#PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where statement_date in ('$beginDate','$EXECUTION_DATE') and statement_type = 1"
isNumCheck=0
#执行加载
streamLoad

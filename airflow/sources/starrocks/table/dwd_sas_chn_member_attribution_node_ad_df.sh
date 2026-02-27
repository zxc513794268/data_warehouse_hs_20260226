#!/bin/bash
# -*- coding: utf-8 -*-
source ${airflow_home}/template/starrocks/starrocks.sh

# 查询hive表的SQL 全量同步
QUERY_SQL="SELECT id,member_id,node_type,channel_id,ad_event,ad_partner,ad_agency,ad_campaign_id,ad_network_account_id,ad_set_id,appsflyer_id,details,deleted,created_by,created_time,updated_by,updated_time FROM sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df;"

# 导入startrocks库名
SR_DB="${sr_db_dwd}"
# 导入startrocks表名
SR_TBL="dwd_sas_chn_member_attribution_node_ad_df"

# 执行前置SQL 全量同步 truncate
PRE_SQL="truncate table sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df"


#执行加载
streamLoad

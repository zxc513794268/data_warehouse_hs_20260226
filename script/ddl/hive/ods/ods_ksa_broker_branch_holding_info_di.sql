create external table  sahm_ods.ods_ksa_broker_branch_holding_info_di ( 
`ID` string  COMMENT "主键id" ,
`NAME` string  COMMENT "名称" ,
`CUSTODIAN_ID` string  COMMENT "托管商id" ,
`CUSTODIAN_NAME` string  COMMENT "托管商名称" ,
`MARGIN_FLAG` string  COMMENT "孖展标志" ,
`MONEY_FLAG` string  COMMENT "钱交付标志" ,
`SECURITY_FLAG` string  COMMENT "股票标识" ,
`CURRENCY` string  COMMENT "币种" ,
`ATTENTION` string  COMMENT "注意事项" ,
`DETAIL` string  COMMENT "详情" ,
`REMARK` string  COMMENT "备注" ,
`CTM_CUSTODIAN_ID` string  COMMENT "配对托管商id" ,
`CTM_BRANCH_ID` string  COMMENT "配对子仓id" ,
`STATUS` string  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` string  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`CODE` string  COMMENT "编码" ,
`EXTERNAL_NUM` string  COMMENT "子仓外部编号" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_broker_branch_holding_info_di' 
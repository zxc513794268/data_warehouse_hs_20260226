create external table  sahm_ods.ods_ksa_bssjs_trade_rectify_msg_di ( 
`ID` string  COMMENT "ID" ,
`MARKET` string  COMMENT "市场" ,
`TRADE_DATE` string  COMMENT "交易日" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`FROM_SUCCESS_ENTRUST_ID` string  COMMENT "原单成交ID" ,
`HEDGING_SUCCESS_ENTRUST_ID` string  COMMENT "单成交ID" ,
`TO_SUCCESS_ENTRUST_ID` string  COMMENT "改后单成交ID" ,
`FROM_ASSET_ACCOUNT_ID` string  COMMENT "原单证券账号ID" ,
`TO_ASSET_ACCOUNT_ID` string  COMMENT "该后单证券账号ID" ,
`STATUS` string  COMMENT "消息处理状态，0：未开始；1：正在处理；9：完成" ,
`STATUS_REDO_COUNT_DOWN` string  COMMENT "状态重做次数" ,
`STATUS_CHANGED_TIME` string  COMMENT "状态变更时间" ,
`FLAG_BIT` string  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" )
comment ''
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_ksa_bssjs_trade_rectify_msg_di' 
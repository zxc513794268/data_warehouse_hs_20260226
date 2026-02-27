create external table  sahm_dwd.dwd_sas_trd_settlement_detail_record_pat_di ( 
`ID` bigint  COMMENT "ID" ,
`CLIENT_ID` string  COMMENT "客户号",
`FUND_ACCOUNT` string  COMMENT "资金号",
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`TRADE_TYPE` int  COMMENT "类型，1-交易，2-非交易" ,
`TRADE_DATE` string  COMMENT " 交易日" ,
`BALANCE_LOG_DATE` string  COMMENT " 营业日" ,
`FROM_SOURCE_ID` bigint  COMMENT " 来源ID" ,
`MARKET` int  COMMENT "市场" ,
`TRADE_PLATFORM` int  COMMENT "交易平台" ,
`BSS_ORDER_ID` bigint  COMMENT "订单ID" ,
`BSS_SUCCESS_ID` bigint  COMMENT "订单ID" ,
`DVP_SEQUENCE_NUMBER` string  COMMENT "清算文件中的字段DVP_SEQUENCE_NUMBER" ,
`INTENT_SETTLEMENT_DATE` int  COMMENT "预计交收日期" ,
`ACCOUNT_OWNER_ID` bigint  COMMENT "客户ID" ,
`ASSET_ACCOUNT_ID` bigint  COMMENT "资产ID" ,
`ENTRUST_SIDE` int  COMMENT "交易方向" ,
`STOCK_ID` bigint  COMMENT "证券基础信息ID" ,
`STOCK_CODE` string  COMMENT "证券代码" ,
`QUANTITY` decimal(32,9)  COMMENT "成交数量" ,
`PARTY_SETTLE_QUANTITY` decimal(32,9)  COMMENT "上手已交收数量" ,
`PRICE` decimal(32,9)  COMMENT "成交价格" ,
`AMOUNT` decimal(32,9)  COMMENT "成交金额（不含费用）" ,
`NET_AMOUNT` decimal(32,9)  COMMENT "成交金额（含费用）" ,
`FEE_AMOUNT` decimal(32,9)  COMMENT "费用" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`SETTLEMENT_DATE` int  COMMENT "实际交收日期" ,
`SETTLEMENT_STATUS` int  COMMENT "交收状态1，Settled :指成功交收的2，Unsettled：指待交收的3，Failed：指交收失败的4, Delayed：指延迟交收的5，Canceld：取消,-99，删除" ,
`TRADE_VIEW_ID` bigint  COMMENT "合单表ID" ,
`FARE0` decimal(32,9)  COMMENT "港股：佣金、美股：佣金、A股通：佣金" ,
`FARE1` decimal(32,9)  COMMENT "港股：印花税、美股：证监会费、A股通：印花税" ,
`FARE2` decimal(32,9)  COMMENT "港股：交易费、美股：交易活动费、A股通：经手费" ,
`FARE3` decimal(32,9)  COMMENT "港股：交易征费、美股： 暂无、A股通：过户费" ,
`FARE4` decimal(32,9)  COMMENT "港股：暂无、美股： 期权监管费、A股通：暂无" ,
`FARE5` decimal(32,9)  COMMENT "港股：暂无、美股： 期权清算费、A股通：暂无" ,
`FARE6` decimal(32,9)  COMMENT "平台使用费" ,
`FARE7` decimal(32,9)  COMMENT "港股：暂无、美股： 交易所费用、A股通：暂无" ,
`FARE8` decimal(32,9)  COMMENT "港股A股：交易系统使用费、美股：无" ,
`FARE9` decimal(32,9)  COMMENT "港股:财汇局交易徵费" ,
`FAREX` decimal(32,9)  COMMENT "港股：交收费、美股：交收费、A股通：证管费" ,
`FAREY` decimal(32,9)  COMMENT "未知费用" ,
`SETTLE_AMOUNT` decimal(32,9)  COMMENT "已交收金额（不含费用）" ,
`SETTLE_NET_AMOUNT` decimal(32,9)  COMMENT "已交收金额（含费用）" ,
`SETTLE_FEE_AMOUNT` decimal(32,9)  COMMENT "已交收费用" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展JSON数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`BUYIN_BOARD` int  COMMENT "板块标识符" ,
`BUYIN_DIRECTION` int  COMMENT "buyin买卖方向" ,
`STATUS` int  COMMENT "状态" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_trd_settlement_detail_record_pat_di' 
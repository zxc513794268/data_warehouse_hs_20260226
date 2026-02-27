-- 发票数据
DROP TABLE IF EXISTS sahm_ads.ads_sa_bss_report_transaction_enquiry_di;
	CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_transaction_enquiry_di`(
	  `report_date` string COMMENT '报表日期',
	  `trade_date` string COMMENT '交易日期',
	  `sett_date` string COMMENT '交收日期',
	  `ref_no` string COMMENT '交易合同号',
	  `client_id` string COMMENT 'BSS客户号',
	  `client_status` string COMMENT '客户状态',
	  `org_flag` string COMMENT '客户类型',
	  `fund_account` string COMMENT '资金号',
	  `client_code` string COMMENT 'BSS客户号-资金号(账户属性)',
	  `english_name` string COMMENT 'BSS客户名',
	  `b_s` string COMMENT '交易方向：B代表买，S代表卖',
	  `shortsell` string COMMENT '交易方向 3和4，卖出开仓，买入平仓，展示为Y ，为N',
	  `total_quantity` decimal(32,9) COMMENT '成交总数量',
	  `average_price` decimal(32,9) COMMENT '成交均价格',
	  `stock_code` string COMMENT '股票代码',
	  `stock_name` string COMMENT '股票名称',
	  `stock_type` string COMMENT '股票类型',
	  `money_type` string COMMENT '结算币种',
	  `market` string COMMENT '市场代码',
	  `settle_category` string COMMENT '结算方式',
	  `amount` decimal(32,9) COMMENT '成交总金额',
	  `total_cost` decimal(32,9) COMMENT '成交总费用',
	  `settle_amount` decimal(32,9) COMMENT '成交净金额',
	  `adviser_account` string COMMENT '经纪人',
	  `ibond_interest` decimal(32,9) COMMENT '买卖债券的利息',
	  `fare0` decimal(32,9) COMMENT 'Commission',
	  `fare1` decimal(32,9) COMMENT 'k:Stamp Duty  P\; US SEC Fee SA: CMA Fee  ',
	  `fare2` decimal(32,9) COMMENT 'k:Trading Fee  P\;Transaction activity fee SA: Exchange Fee  ',
	  `fare3` decimal(32,9) COMMENT 'k:SFC Transaction Levy  SA:Settlement Fee ',
	  `fare4` decimal(32,9) COMMENT 'K: P:Option Regulatory Fee SA:Safekeeping Fee',
	  `fare5` decimal(32,9) COMMENT 'P:Option clearing fee SA:Clearing Fee',
	  `fare6` decimal(32,9) COMMENT 'K:Platform fee P:Platform fee',
	  `fare7` decimal(32,9) COMMENT 'K:ibond Interest ibond P:Exchange Fee',
	  `fare8` decimal(32,9) COMMENT 'K:Trading Tariff',
	  `fare9` decimal(32,9) COMMENT 'K:FRC_Levy',
      `farex` decimal(32,9) COMMENT 'K:CCASS Fee P:Delivery Fee SA:VAT',
	  `price_detail` string COMMENT '单笔交易详情',
	  `assignment` string COMMENT '期权指派流水标记',
	  `trade_match_id_from_party` string COMMENT '从上手券商或交易所获取的交易戳合ID',
      `trade_platform` string COMMENT '交易平台',
      `rectified_type` string COMMENT '成交纠正类型:纠正新单-Reassigned,纠正取消-Rectified,正常为null',
      `product` string COMMENT '客户融资合约信息:MU(MURABAHA  Margin)/FM(Free Margin Trading)/N/NA(cash or magin时)',
	  `created_by` string COMMENT '创建人',
	  `updated_by` string COMMENT '更新人',
	  `created_time` timestamp COMMENT '创建时间',
	  `updated_time` timestamp COMMENT '更新时间',
	  `is_va_etf`    INT       COMMENT  '股票是否虚拟货币'
	  )
	COMMENT '8号报表-客户交易费用明细'
	PARTITIONED BY (
	  `ds` string)
	ROW FORMAT SERDE
	  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
	STORED AS INPUTFORMAT
	  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
	OUTPUTFORMAT
	  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';

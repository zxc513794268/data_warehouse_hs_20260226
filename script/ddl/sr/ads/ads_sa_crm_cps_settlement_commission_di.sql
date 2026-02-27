    CREATE TABLE `sahm_ads`.`ads_sa_crm_cps_settlement_commission_di` (
      `member_id` BIGINT COMMENT '用户ID',
      `init_date` DATE COMMENT '数据日期',
      `stock_type` BIGINT COMMENT '股票类型',
      `account_owner_id` BIGINT COMMENT '客户账户',
      `asset_account_id` BIGINT COMMENT '客户资金账户',
      `order_id`    BIGINT COMMENT '订单id',
      `combination_id` varchar(100) COMMENT '排序id:init_date(int)+资金账号+订单id',
      `sequence_no_list` varchar(800) COMMENT '流水号(格式：xx@xx@xx)',
      `entrust_bs` TINYINT COMMENT '买卖方向:1-buy买，2-sell卖(13为buy-1，24为sell-2)',
      `settle_time` DATE COMMENT '最近一次交收日期',
      `trade_date` DATE COMMENT '交易日期',
      `trade_time` DATETIME COMMENT '订单成交时间',
      `exchange_type`  VARCHAR(20) COMMENT '市场:SA-沙股，P-美股，K-港股（当前有沙股和美股）',
      `money_type`  VARCHAR(20) COMMENT '币种',
      `stock_code` VARCHAR(400) COMMENT '股票代码',
      `security_id` BIGINT COMMENT '股票ID',
      `stock_name` VARCHAR(200) COMMENT '股票名称',
      `settle_status` INT COMMENT '交收状态：1-交收结束，2-交收进行中,-99删除',
      `trade_amount` DECIMAL(32,9) COMMENT '成交金额',
      `trade_net_amount` decimal(32,9) COMMENT '成交金额(含费用，即交收金额)',
      `trade_quantity` DECIMAL(32,9) COMMENT '成交数量',
      `settle_quantity` DECIMAL(32,9) COMMENT '已交收数量',
      `settle_type` INT COMMENT '交收类型:1-all settled全部交收结束,2-Partially settled部分交收结束,3-unsettled待交收,-99删除',
      `commission_rate` DECIMAL(32,9) COMMENT '佣金比例',
      `commission` DECIMAL(32,9) COMMENT '佣金',
      `commission_exchange` decimal(32,9) COMMENT '换汇SAR的佣金',
      `exchange_rate` decimal(32,9) COMMENT '换汇SAR账面汇率',
      `fare1` DECIMAL(32,9) COMMENT '印花税(沙特:CMA Fee)',
      `fare2` DECIMAL(32,9) COMMENT '交易费(沙特:Exchange Fee)',
      `fare3` DECIMAL(32,9) COMMENT '交易征费(沙特:Settlement Fee)',
      `fare4` DECIMAL(32,9) COMMENT '待用1(沙特:SafeKeeping Fee)',
      `fare5` DECIMAL(32,9) COMMENT '待用2(沙特:Clearing Fee)',
      `fare6` DECIMAL(32,9) COMMENT '待用3',
      `fare7` DECIMAL(32,9) COMMENT '待用4',
      `fare8` DECIMAL(32,9) COMMENT '待用5',
      `fare9` DECIMAL(32,9) COMMENT '',
      `farex` DECIMAL(32,9) COMMENT '结算费(沙特:VAT)',
      `farey` DECIMAL(32,9) COMMENT '',
      `created_by` VARCHAR(50) COMMENT '创建人',
      `updated_by` VARCHAR(50) COMMENT '更新人',
      `created_time` DATETIME COMMENT '创建时间',
      `updated_time` DATETIME COMMENT '更新时间'
    ) ENGINE=OLAP
    DUPLICATE KEY(`member_id`,`init_date`)
    COMMENT "CPS用户交易订单交收表"
    DISTRIBUTED BY HASH(member_id) BUCKETS 6
    PROPERTIES(
         "replication_num" = "3"
         , "in_memory" = "false"
         , "storage_format" = "DEFAULT"
         , "enable_persistent_index" = "true"
         , "compression" = "LZ4"
    );
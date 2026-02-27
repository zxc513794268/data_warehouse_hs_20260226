/*
@author:   junpeng.quan
@time:     2025/5/22 20:50
@version:  1.0.0
@desc:     期权交易用户历史交易数据
@modify:   
*/

USE sahm_ads;

DROP TABLE IF EXISTS ads_sa_email_client_option_trade_data_df;

CREATE EXTERNAL TABLE ads_sa_email_client_option_trade_data_df
(
    `hs_no`                                  STRING COMMENT 'sahm id',
    `member_id`                              STRING COMMENT 'member id',
    `deposit_attribution_channel`            STRING COMMENT '入金归因channle渠道',
    `inviter_member_id`                      STRING COMMENT '邀请人member id',
    `reg_date`                               STRING COMMENT '首次注册时间',
    `assets_in_date`                         STRING COMMENT '首次入资时间',
    `first_trade_option_status`              INT COMMENT '首次交易是否为期权: 1-是；0-否',
    `us_net_asset`                           DECIMAL(32, 9) COMMENT '当前美元净资产usd',
    `sa_net_asset`                           DECIMAL(32, 9) COMMENT '当前沙币净资产sar',
    `asset_in_balance`                       DECIMAL(32, 9) COMMENT '历史入资usd',
    `option_holding_qty`                     BIGINT COMMENT '当前期权持仓张数',
    `option_holding_mkt`                     DECIMAL(32, 9) COMMENT '当前期权持仓市值usd',
    `option_trade_qty_his`                   BIGINT COMMENT '历史期权交易张数',
    `option_trade_commission_his`            DECIMAL(32, 9) COMMENT '历史期权交易佣金usd',
    `option_trade_agency_his`                DECIMAL(32, 9) COMMENT '历史期权交易代收费usd',
    `first_stock_option_trade_time`          STRING COMMENT '首次股票期权交易时间',
    `first_index_option_trade_time`          STRING COMMENT '首次指数期权交易时间',
    `first_option_trade_code`                STRING COMMENT '首次期权交易标的',
    `last_option_trade_time`                 STRING COMMENT '最后期权交易时间',
    `curr_mth_stock_option_trade_qty`        BIGINT COMMENT '当月股票期权交易张数',
    `curr_mth_stock_option_trade_cnt`        BIGINT COMMENT '当月股票期权交易笔数',
    `curr_mth_stock_option_trade_commission` DECIMAL(32, 9) COMMENT '当月股票期权交易佣金',
    `curr_mth_index_option_trade_qty`        BIGINT COMMENT '当月指数期权交易张数',
    `curr_mth_index_option_trade_cnt`        BIGINT COMMENT '当月指数期权交易笔数',
    `curr_mth_index_option_trade_commission` DECIMAL(32, 9) COMMENT '当月指数期权交易佣金',
    `prev_mth_stock_option_trade_qty`        BIGINT COMMENT '上月股票期权交易张数',
    `prev_mth_stock_option_trade_cnt`        BIGINT COMMENT '上月股票期权交易笔数',
    `prev_mth_stock_option_trade_commission` DECIMAL(32, 9) COMMENT '上月股票期权交易佣金',
    `prev_mth_index_option_trade_qty`        BIGINT COMMENT '上月指数期权交易张数',
    `prev_mth_index_option_trade_cnt`        BIGINT COMMENT '上月指数期权交易笔数',
    `prev_mth_index_option_trade_commission` DECIMAL(32, 9) COMMENT '上月指数期权交易佣金',
    `curr_mth_sa_trade_cnt`                  BIGINT COMMENT '当月沙股交易笔数',
    `curr_mth_us_stock_trade_cnt`            BIGINT COMMENT '当月美股（除期权）交易笔数',
    `prev_mth_sa_trade_cnt`                  BIGINT COMMENT '上月沙股交易笔数',
    `prev_mth_us_stock_trade_cnt`            BIGINT COMMENT '上月美股（除期权）交易笔数',
    `total_sell_option_balance_his`          DECIMAL(32, 9) COMMENT '历史期权卖出总额',
    `total_buy_option_balance_his`           DECIMAL(32, 9) COMMENT '历史期权买入总额',
    `created_time`                           TIMESTAMP COMMENT '数据创建时间'
)
    COMMENT '历史期权交易用户交易数据(运营)'
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
    STORED AS INPUTFORMAT
        'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
        OUTPUTFORMAT
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';
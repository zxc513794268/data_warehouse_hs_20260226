CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_client_user_churn_event_di
(
    member_id                              BIGINT           COMMENT '用户id',
    sell_giftedstock_count                 INT              COMMENT '累计卖出赠股笔数 只有is_onlysell_giftedstock=1的用户才有意义',
    last_assets_in_date                    STRING           COMMENT '截止到当天最后一次入资日期 yyyy-MM-dd',
    last_trade_date                        STRING           COMMENT '截止到当天最后一次交易日期 yyyy-MM-dd',
    his_traded_commission                  DECIMAL(32,9)    COMMENT '历史至当天累计交易佣金SAR',
    is_onlysell_giftedstock                INT              COMMENT '是否只卖出赠股行为符合条件用户：0-否 1-是',
    is_day_churn                           INT              COMMENT '当天是否日流失用户：0-否 1-是',
    is_week_churn                          INT              COMMENT '当天是否周流失用户：0-否 1-是',
    is_month_churn                         INT              COMMENT '当天是否月流失用户：0-否 1-是',
    is_us_trade_inactive                   INT              COMMENT '当天美股交易沉默用户：0-否 1-是',
    is_sa_trade_inactive                   INT              COMMENT '当天沙股交易沉默用户：0-否 1-是',
    is_all_trade_inactive                  INT              COMMENT '当天(不区分市场)交易沉默用户：0-否 1-是',
    is_us_trade_churn                      INT              COMMENT '当天美股交易流失用户：0-否 1-是',
    is_sa_trade_churn                      INT              COMMENT '当天沙股交易流失用户：0-否 1-是',
    is_all_trade_churn                     INT              COMMENT '当天(不区分市场)交易流失用户：0-否 1-是',
    is_first_time_day_churn                INT              COMMENT '是否首次标记为日流失用户：0-否 1-是',
    is_first_time_week_churn               INT              COMMENT '是否首次标记为周流失用户：0-否 1-是',
    is_first_time_month_churn              INT              COMMENT '是否首次标记为月流失用户：0-否 1-是',
    is_first_time_us_trade_inactive        INT              COMMENT '是否首次标记为美股交易沉默用户：0-否 1-是',
    is_first_time_sa_trade_inactive        INT              COMMENT '是否首次标记为沙股交易沉默用户：0-否 1-是',
    is_first_time_all_trade_inactive       INT              COMMENT '是否首次标记为(不区分市场)交易沉默用户：0-否 1-是',
    is_first_time_us_trade_churn           INT              COMMENT '是否首次标记为美股交易流失用户：0-否 1-是',
    is_first_time_sa_trade_churn           INT              COMMENT '是否首次标记为沙股交易流失用户：0-否 1-是',
    is_first_time_all_trade_churn          INT              COMMENT '是否首次标记为(不区分市场)交易流失用户：0-否 1-是',
    assets_in_balance_sar_current_day      DECIMAL(32,9)    COMMENT '当日入资金额SAR 每天0点开始算',
    assets_in_balance_sar_current_week     DECIMAL(32,9)    COMMENT '当周入资金额SAR 每周日到周六结束',
    assets_in_balance_sar_current_month    DECIMAL(32,9)    COMMENT '当月入资金额SAR 每个月1号开始算',
    assets_out_balance_sar_current_day     DECIMAL(32,9)    COMMENT '当日出资金额SAR 每天0点开始算',
    assets_out_balance_sar_current_week    DECIMAL(32,9)    COMMENT '当周出资金额SAR 每周日到周六结束',
    assets_out_balance_sar_current_month   DECIMAL(32,9)    COMMENT '当月出资金额SAR 每个月1号开始算',
    assets_in_times_current_day            INT              COMMENT '当日入资次数 每天0点开始算',
    assets_in_times_current_week           INT              COMMENT '当周入资次数 每周日到周六结束',
    assets_in_times_current_month          INT              COMMENT '当月入资次数 每个月1号开始算',
    assets_out_times_current_day           INT              COMMENT '当日出资次数 每天0点开始算',
    assets_out_times_current_week          INT              COMMENT '当周出资次数 每周日到周六结束',
    assets_out_times_current_month         INT              COMMENT '当月出资次数 每个月1号开始算',
    last_assets_out_assets_in_times        INT              COMMENT '截止到当天最后一次出资后截止到当日的入资次数',
    last_assets_out_trade_count            INT              COMMENT '截止到当天最后一次出资后截止到当日的交易笔数',
    event_time                             STRING           COMMENT '事件时间字符串 每天运行时间0点',
    first_date_of_this_week                STRING           COMMENT '该周第一天',
    is_end_date_of_this_week               INT              COMMENT '是否该周最后一天',
    is_end_date_of_this_month              INT              COMMENT '是否该月最后一天',
    updated_time                           timestamp        COMMENT '写入该行数据的时间'
) COMMENT '只卖出赠股和沉默流失行为事件'
    PARTITIONED BY (ds STRING COMMENT '分区字段,计算日期 业务主键:ds+member_id')
    STORED AS PARQUET
LOCATION
  'oss://sahm-hs-onedata-prod/batch/sahm_ads/ads_sa_data_client_user_churn_event_di';


-- 插入画像的配置表中
INSERT INTO hs_portrait.portrait_event_table ( table_name
                                             , `type`
                                             , status
                                             , column_info
                                             , remark
                                             , deleted
                                             , created_by
                                             , create_time
                                             , updated_by
                                             , update_time)
VALUES ( 'ads_sa_data_client_user_churn_event_di'
       , 2
       , 1
       , '[{"column": "member_id", "COMMENT": "用户id", "dataType": "INT"}, {"column": "his_traded_commission", "COMMENT": "历史至当天累计交易佣金SAR", "dataType": "decimal(32,9)"}, {"column": "is_onlysell_giftedstock", "COMMENT": "是否只卖出赠股行为符合条件用户：0-否 1-是", "dataType": "int"}, {"column": "is_day_churn", "COMMENT": "当天是否日流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_week_churn", "COMMENT": "当天是否周流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_month_churn", "COMMENT": "当天是否月流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_us_trade_inactive", "COMMENT": "当天美股交易沉默用户：0-否 1-是", "dataType": "int"}, {"column": "is_sa_trade_inactive", "COMMENT": "当天沙股交易沉默用户：0-否 1-是", "dataType": "int"}, {"column": "is_all_trade_inactive", "COMMENT": "当天(不区分市场)交易沉默用户：0-否 1-是", "dataType": "int"}, {"column": "is_us_trade_churn", "COMMENT": "当天美股交易流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_sa_trade_churn", "COMMENT": "当天沙股交易流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_all_trade_churn", "COMMENT": "当天(不区分市场)交易流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_day_churn", "COMMENT": "是否首次标记为日流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_week_churn", "COMMENT": "是否首次标记为周流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_month_churn", "COMMENT": "是否首次标记为月流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_us_trade_inactive", "COMMENT": "是否首次标记为美股交易沉默用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_sa_trade_inactive", "COMMENT": "是否首次标记为沙股交易沉默用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_all_trade_inactive", "COMMENT": "是否首次标记为(不区分市场)交易沉默用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_us_trade_churn", "COMMENT": "是否首次标记为美股交易流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_sa_trade_churn", "COMMENT": "是否首次标记为沙股交易流失用户：0-否 1-是", "dataType": "int"}, {"column": "is_first_time_all_trade_churn", "COMMENT": "是否首次标记为(不区分市场)交易流失用户：0-否 1-是", "dataType": "int"}, {"column": "assets_in_balance_sar_current_day", "COMMENT": "当日入资金额SAR 每天0点开始算", "dataType": "decimal(32,9)"}, {"column": "assets_in_balance_sar_current_week", "COMMENT": "当周入资金额SAR 每周日到周六结束", "dataType": "decimal(32,9)"}, {"column": "assets_in_balance_sar_current_month", "COMMENT": "当月入资金额SAR 每个月1号开始算", "dataType": "decimal(32,9)"}, {"column": "assets_out_balance_sar_current_day", "COMMENT": "当日出资金额SAR 每天0点开始算", "dataType": "decimal(32,9)"}, {"column": "assets_out_balance_sar_current_week", "COMMENT": "当周出资金额SAR 每周日到周六结束", "dataType": "decimal(32,9)"}, {"column": "assets_out_balance_sar_current_month", "COMMENT": "当月出资金额SAR 每个月1号开始算", "dataType": "decimal(32,9)"}, {"column": "assets_in_times_current_day", "COMMENT": "当日入资次数 每天0点开始算", "dataType": "int"}, {"column": "assets_in_times_current_week", "COMMENT": "当周入资次数 每周日到周六结束", "dataType": "int"}, {"column": "assets_in_times_current_month", "COMMENT": "当月入资次数 每个月1号开始算", "dataType": "int"}, {"column": "assets_out_times_current_day", "COMMENT": "当日出资次数 每天0点开始算", "dataType": "int"}, {"column": "assets_out_times_current_week", "COMMENT": "当周出资次数 每周日到周六结束", "dataType": "int"}, {"column": "assets_out_times_current_month", "COMMENT": "当月出资次数 每个月1号开始算", "dataType": "int"}, {"column": "last_assets_out_assets_in_times", "COMMENT": "截止到当天最后一次出资后截止到当日的入资次数", "dataType": "int"}, {"column": "last_assets_out_trade_count", "COMMENT": "截止到当天最后一次出资后截止到当日的交易笔数", "dataType": "int"}, {"column": "event_time", "COMMENT": "事件时间字符串 每天运行时间0点", "dataType": "string"},{"column": "first_date_of_this_week", "COMMENT": "该周第一天", "dataType": "string"},{"column": "is_end_date_of_this_week", "COMMENT": "是否该周最后一天", "dataType": "int"},{"column": "is_end_date_of_this_month", "COMMENT": "是否该月最后一天", "dataType": "int"}]'
       , 'Sahm用户标签-只卖出赠股和沉默流失行为事件'
       , 0
       , 'richard.liu'
       , CURRENT_TIMESTAMP()
       , 'richard.liu'
       , CURRENT_TIMESTAMP());








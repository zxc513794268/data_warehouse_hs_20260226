-- 总共依赖2张表
-- dim(1张):
-- 1:sahm_dim.dim_sa_pub_settle_exchange_rate_df
-- dws(1张):
-- 2:sahm_dws.dws_sas_trd_client_trade_success_detail_di


-- 上一个沙股交易日 shell中处理为start_date
SET hivevar:last_trade_date =${start_date}; -- 上一个交易日
SET hivevar:execution_date =${end_date};
-- 当前执行日期

-- 汇率
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp_to_usd_rate;
CREATE TABLE tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp_to_usd_rate STORED AS PARQUET AS
SELECT balance_log_date
     , origin_currency
     , dest_currency
     , rate
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date IN ('${last_trade_date}', '${execution_date}')
  AND calculate_method = 0
  AND exchange_rate_type = 2 -- 2:账面汇率
  AND dest_currency = 'USD';

DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp_to_sar_rate;
CREATE TABLE tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp_to_sar_rate STORED AS PARQUET AS
SELECT balance_log_date
     , origin_currency
     , dest_currency
     , rate
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date IN ('${last_trade_date}', '${execution_date}')
  AND calculate_method = 0
  AND exchange_rate_type = 2 -- 2:账面汇率
  AND dest_currency = 'SAR' -- 1:CNY 2:HKD 4:USD 32:SAR
;

-- 用户画像-客户成交合约临时表
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp STORED AS PARQUET AS
SELECT dtl.init_date                                                                                                                          -- 交易录入日期
     , dtl.member_id                                                                                                                          -- 用户ID
     , dtl.client_id                                                                                                                          -- 客户账户(去首位)
     , dtl.asset_account_id                                                                                                                   -- 客户资金账户
     , dtl.account_owner_id                                                                                                                   -- 客户账户
     , dtl.fund_account                                                                                                                       -- 资金账户
     , dtl.sequence_no                                                                                                                        -- 流水号
     , dtl.stock_code                                                                                                                         -- 股票代码
     , dtl.security_code                                                                                                                      -- 股票代码-BSS
     , dtl.stock_name                                                                                                                         -- 股票名称
     , dtl.stock_name_en                                                                                                                      -- 股票英文名称
     , dtl.stock_id                                                                                                                           -- 股票id
     , dtl.entrust_bs                                                                                                                         -- 买卖方向
     , dtl.entrust_way                                                                                                                        -- 委托方式
     , dtl.money_type                                                                                                                         -- 交收币种
     , dtl.exchange_type                                                                                                                      -- 交易市场
     , dtl.security_type                                                                                                                      -- 证券类型
     , dtl.stock_type                                                                                                                         -- 股票类型
     , dtl.stock_plate                                                                                                                        -- 股票所属板块
     , dtl.trade_platform                                                                                                                     -- 交易平台
     , dtl.session_type                                                                                                                       -- 是否是暗盘
     , dtl.entrust_cnt                                                                                                                        -- 委托单数量(成交表去重)
     , dtl.total_quantity
     , tsar.rate                                                                                                          AS to_sar_rate
     , tusd.rate                                                                                                          AS to_usd_rate      -- 总成交量
     , dtl.average_price                                                                                                                      -- 平均价格
     , IF(dtl.money_type = 'SAR', dtl.average_price, dtl.average_price * tsar.rate)                                       AS average_price_sa
     , IF(dtl.money_type = 'USD', dtl.average_price, dtl.average_price * tusd.rate)                                       AS average_price_usd
     , dtl.balance                                                                                                        AS trade_balance    -- 交易金额
     , IF(dtl.money_type = 'SAR', dtl.balance, dtl.balance * tsar.rate)                                                   AS trade_balance_sa
     , IF(dtl.money_type = 'USD', dtl.balance, dtl.balance * tusd.rate)                                                   AS trade_balance_usd
     , dtl.clear_balance                                                                                                                      -- 交收金额
     , IF(dtl.money_type = 'SAR', dtl.clear_balance, dtl.clear_balance * tsar.rate)                                       AS clear_balance_sa
     , IF(dtl.money_type = 'USD', dtl.clear_balance, dtl.clear_balance * tusd.rate)                                       AS clear_balance_usd
     , ABS(dtl.clear_balance - balance)                                                                                   AS trade_income     -- 交易收入
     , IF(dtl.money_type = 'SAR', ABS(dtl.clear_balance - dtl.balance), ABS(dtl.clear_balance - dtl.balance) * tsar.rate) AS trade_income_sa
     , IF(dtl.money_type = 'USD', ABS(dtl.clear_balance - dtl.balance), ABS(dtl.clear_balance - dtl.balance) * tusd.rate) AS trade_income_usd
     , dtl.date_back                                                                                                                          -- 交收日期
     , dtl.entrust_no_str                                                                                                                     -- 委托单(成交表去重拼接字符串)
     , dtl.clear_date                                                                                                                         -- 清算日期
     , dtl.trade_date                                                                                                                         -- 交易日期
     , dtl.date_back_fund                                                                                                                     -- 钱交收日期
     , dtl.date_back_stk                                                                                                                      -- 券交收日期
     , dtl.fare0                                                                                                          AS trade_commission -- 佣金（沙特:Commission）
     , IF(dtl.money_type = 'SAR', dtl.fare0, dtl.fare0 * tsar.rate)                                                       AS trade_commission_sa
     , IF(dtl.money_type = 'USD', dtl.fare0, dtl.fare0 * tusd.rate)                                                       AS trade_commission_usd
     , dtl.fare1                                                                                                                              -- 印花税(沙特:CMA Fee)
     , IF(dtl.money_type = 'SAR', dtl.fare1, dtl.fare1 * tsar.rate)                                                       AS fare1_sa
     , IF(dtl.money_type = 'USD', dtl.fare1, dtl.fare1 * tusd.rate)                                                       AS fare1_usd
     , dtl.fare2                                                                                                                              -- 交易费(沙特:Exchange Fee)
     , IF(dtl.money_type = 'SAR', dtl.fare2, dtl.fare2 * tsar.rate)                                                       AS fare2_sa
     , IF(dtl.money_type = 'USD', dtl.fare2, dtl.fare2 * tusd.rate)                                                       AS fare2_usd
     , dtl.fare3                                                                                                                              -- 交易征费(沙特:Settlement Fee)
     , IF(dtl.money_type = 'SAR', dtl.fare3, dtl.fare3 * tsar.rate)                                                       AS fare3_sa
     , IF(dtl.money_type = 'USD', dtl.fare3, dtl.fare3 * tusd.rate)                                                       AS fare3_usd
     , dtl.fare4                                                                                                                              -- 待用1(沙特:SafeKeeping Fee)
     , IF(dtl.money_type = 'SAR', dtl.fare4, dtl.fare4 * tsar.rate)                                                       AS fare4_sa
     , IF(dtl.money_type = 'USD', dtl.fare4, dtl.fare4 * tusd.rate)                                                       AS fare4_usd
     , dtl.fare5                                                                                                                              -- 待用2(沙特:Clearing Fee)
     , IF(dtl.money_type = 'SAR', dtl.fare5, dtl.fare5 * tsar.rate)                                                       AS fare5_sa
     , IF(dtl.money_type = 'USD', dtl.fare5, dtl.fare5 * tusd.rate)                                                       AS fare5_usd
     , dtl.fare6                                                                                                                              -- 待用3
     , IF(dtl.money_type = 'SAR', dtl.fare6, dtl.fare6 * tsar.rate)                                                       AS fare6_sa
     , IF(dtl.money_type = 'USD', dtl.fare6, dtl.fare6 * tusd.rate)                                                       AS fare6_usd
     , dtl.fare7                                                                                                                              -- 待用4
     , IF(dtl.money_type = 'SAR', dtl.fare7, dtl.fare7 * tsar.rate)                                                       AS fare7_sa
     , IF(dtl.money_type = 'USD', dtl.fare7, dtl.fare7 * tusd.rate)                                                       AS fare7_usd
     , dtl.fare8                                                                                                                              -- 待用5
     , IF(dtl.money_type = 'SAR', dtl.fare8, dtl.fare8 * tsar.rate)                                                       AS fare8_sa
     , IF(dtl.money_type = 'USD', dtl.fare8, dtl.fare8 * tusd.rate)                                                       AS fare8_usd
     , dtl.farex                                                                                                                              -- 结算费(沙特:VAT)
     , IF(dtl.money_type = 'SAR', dtl.farex, dtl.farex * tsar.rate)                                                       AS farex_sa
     , IF(dtl.money_type = 'USD', dtl.farex, dtl.farex * tusd.rate)                                                       AS farex_usd
     , dtl.fare9                                                                                                                              -- 待用9
     , IF(dtl.money_type = 'SAR', dtl.fare9, dtl.fare9 * tsar.rate)                                                       AS fare9_sa
     , IF(dtl.money_type = 'USD', dtl.fare9, dtl.fare9 * tusd.rate)                                                       AS fare9_usd
     , dtl.from_source_id                                                                                                                     -- 幂等字段
     , dtl.from_source_type                                                                                                                   -- 幂等字段
     , dtl.verify_md5                                                                                                                         -- 校验MD5
     , dtl.flag_bit                                                                                                                           -- 标志位
     , dtl.features                                                                                                                           -- 扩展字段
     , dtl.from_source_no                                                                                                                     -- fromSourceType+幂等编号 (恒生历史数据唯一编号)
     , dtl.commission_rate                                                                                                                    -- 佣金率
     , dtl.operator_id                                                                                                                        -- 操作员ID
     , dtl.operator_name                                                                                                                      -- 操作员名
     , dtl.login_id                                                                                                                           -- 登录id
     , dtl.balance_log_date                                                                                                                   -- 营业日期
     , dtl.status                                                                                                                             -- 状态
     , dtl.ibond_interest                                                                                                                     -- 债券应计利息
     , dtl.farey                                                                                                                              -- 未知费用
     , dtl.us_exchange                                                                                                                        -- 送往指定交易所
     , dtl.buyin_board                                                                                                                        -- 板块标识符
     , dtl.buyin_direction                                                                                                                    -- buyin买卖方向
     , dtl.intent_settlement_date                                                                                                             -- 预计交收日期
     , dtl.settlement_date                                                                                                                    -- 实际交收日期
     , dtl.fare0_actual                                                                                                                       -- 实收佣金(备用)
     , IF(dtl.money_type = 'SAR', dtl.fare0_actual, dtl.fare0_actual * tsar.rate)                                         AS fare0_actual_sa
     , IF(dtl.money_type = 'USD', dtl.fare0_actual, dtl.fare0_actual * tusd.rate)                                         AS fare0_actual_usd
     , dtl.trade_exchange01                                                                                                                   -- 每一笔成交交易所(交易摘要)
     , dtl.quantity01                                                                                                                         -- 每一笔成交数量(交易摘要)
     , dtl.price01                                                                                                                            -- 每一笔成交价格(交易摘要)
     , IF(dtl.money_type = 'SAR', dtl.price01, dtl.price01 * tsar.rate)                                                   AS price01_sa
     , IF(dtl.money_type = 'USD', dtl.price01, dtl.price01 * tusd.rate)                                                   AS price01_usd
     , dtl.trade_exchange02                                                                                                                   -- 每一笔成交交易所(结算&待结算)
     , dtl.quantity02                                                                                                                         -- 每一笔成交数量(结算&待结算)
     , dtl.price02                                                                                                                            -- 每一笔成交价格(结算&待结算)
     , IF(dtl.money_type = 'SAR', dtl.price02, dtl.price02 * tsar.rate)                                                   AS price02_sa
     , IF(dtl.money_type = 'USD', dtl.price02, dtl.price02 * tusd.rate)                                                   AS price02_usd
     , dtl.delivery_method                                                                                                                    -- 交收方式
     , dtl.reference                                                                                                                          -- 参考编号(备用)
     , dtl.items                                                                                                                              -- items项目
     , dtl.transaction_type                                                                                                                   -- 交易类型
     , `current_timestamp`()                                                                                              AS created_time     -- 创建时间
     , `current_timestamp`()                                                                                              AS updated_time     -- 更新时间
     , dtl.holder_id                                                                                                                          -- 股东id
     , dtl.product_type                                                                                                                       -- 期权产品类型
     , dtl.is_va_etf                                                                                                                          -- 股票是否VA ETF虚拟货币
     , dtl.ds                                                                                                                                 -- 分区日期
FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di dtl
         LEFT JOIN tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp_to_usd_rate tusd
                   ON dtl.money_type = tusd.origin_currency
                       AND dtl.ds = tusd.balance_log_date
         LEFT JOIN tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp_to_sar_rate tsar
                   ON dtl.money_type = tsar.origin_currency
                       AND dtl.ds = tsar.balance_log_date
WHERE ds IN ('${last_trade_date}', '${execution_date}')
  AND status <> '-99'
  AND (security_type <> 8192 OR (security_type = 8192 AND FLAG_BIT & (2 + 4 + 8) = 0))
  AND member_id IS NOT NULL;

-- 写入正式表
INSERT OVERWRITE TABLE sahm_ads.ads_sa_user_profile_trade_success_detail_di PARTITION (ds)
SELECT init_date              -- 交易录入日期
     , member_id              -- 用户ID
     , client_id              -- 客户账户(去首位)
     , asset_account_id       -- 客户资金账户
     , account_owner_id       -- 客户账户
     , fund_account           -- 资金账户
     , sequence_no            -- 流水号
     , stock_code             -- 股票代码
     , security_code          -- 股票代码-BSS
     , stock_name             -- 股票名称
     , stock_name_en          -- 股票英文名称
     , stock_id               -- 股票id
     , entrust_bs             -- 买卖方向
     , entrust_way            -- 委托方式
     , money_type             -- 交收币种
     , exchange_type          -- 交易市场
     , security_type          -- 证券类型
     , stock_type             -- 股票类型
     , stock_plate            -- 股票所属板块
     , trade_platform         -- 交易平台
     , session_type           -- 是否是暗盘
     , entrust_cnt            -- 委托单数量(成交表去重)
     , total_quantity         -- 总成交量
     , average_price          -- 平均价格
     , average_price_sa       -- 平均价格(沙币)
     , average_price_usd      -- 平均价格(美元)
     , trade_balance          -- 交易金额
     , trade_balance_sa       -- 交易金额(沙币)
     , trade_balance_usd      -- 交易金额(美元)
     , clear_balance          -- 交收金额
     , clear_balance_sa       -- 交收金额沙币)
     , clear_balance_usd      -- 交收金额(美元)
     , trade_income           -- 交易收入
     , trade_income_sa        -- 交易收入(沙币)
     , trade_income_usd       -- 交易收入(美元)
     , date_back              -- 交收日期
     , entrust_no_str         -- 委托单(成交表去重拼接字符串)
     , clear_date             -- 清算日期
     , trade_date             -- 交易日期
     , date_back_fund         -- 钱交收日期
     , date_back_stk          -- 券交收日期
     , trade_commission       -- 佣金（沙特:Commission）
     , trade_commission_sa    -- 佣金（沙特:Commission）
     , trade_commission_usd   -- 佣金（沙特:Commission）(美元)
     , fare1                  -- 印花税(沙特:CMA Fee)
     , fare1_sa               -- 印花税(沙特:CMA Fee)(沙币)
     , fare1_usd              -- 印花税(沙特:CMA Fee)(美元)
     , fare2                  -- 交易费(沙特:Exchange Fee)
     , fare2_sa               -- 交易费(沙特:Exchange Fee)(沙币)
     , fare2_usd              -- 交易费(沙特:Exchange Fee)(美元)
     , fare3                  -- 交易征费(沙特:Settlement Fee)
     , fare3_sa               -- 交易征费(沙特:Settlement Fee)(沙币)
     , fare3_usd              -- 交易征费(沙特:Settlement Fee)(美元)
     , fare4                  -- 待用1(沙特:SafeKeeping Fee)
     , fare4_sa               -- 待用1(沙特:SafeKeeping Fee)(沙币)
     , fare4_usd              -- 待用1(沙特:SafeKeeping Fee)(美元)
     , fare5                  -- 待用2(沙特:Clearing Fee)
     , fare5_sa               -- 待用2(沙特:Clearing Fee)(沙币)
     , fare5_usd              -- 待用2(沙特:Clearing Fee)(美元)
     , fare6                  -- 待用3
     , fare6_sa               -- 待用3(沙币)
     , fare6_usd              -- 待用3(美元)
     , fare7                  -- 待用4
     , fare7_sa               -- 待用4(沙币)
     , fare7_usd              -- 待用4(美元)
     , fare8                  -- 待用5
     , fare8_sa               -- 待用5(沙币)
     , fare8_usd              -- 待用5(美元)
     , farex                  -- 结算费(沙特:VAT)
     , farex_sa               -- 结算费(沙特:VAT)(沙币)
     , farex_usd              -- 结算费(沙特:VAT)(美元)
     , fare9                  -- 待用9
     , fare9_sa               -- 待用9(沙币)
     , fare9_usd              -- 待用9(美元)
     , from_source_id         -- 幂等字段
     , from_source_type       -- 幂等字段
     , verify_md5             -- 校验MD5
     , flag_bit               -- 标志位
     , features               -- 扩展字段
     , from_source_no         -- fromSourceType+幂等编号 (恒生历史数据唯一编号)
     , commission_rate        -- 佣金率
     , operator_id            -- 操作员ID
     , operator_name          -- 操作员名
     , login_id               -- 登录id
     , balance_log_date       -- 营业日期
     , status                 -- 状态
     , ibond_interest         -- 债券应计利息
     , farey                  -- 未知费用
     , us_exchange            -- 送往指定交易所
     , buyin_board            -- 板块标识符
     , buyin_direction        -- buyin买卖方向
     , intent_settlement_date -- 预计交收日期
     , settlement_date        -- 实际交收日期
     , fare0_actual           -- 实收佣金(备用)
     , fare0_actual_sa        -- 实收佣金(备用)(沙币)
     , fare0_actual_usd       -- 实收佣金(备用)
     , trade_exchange01       -- 每一笔成交交易所(交易摘要)
     , quantity01             -- 每一笔成交数量(交易摘要)
     , price01                -- 每一笔成交价格(交易摘要)
     , price01_sa             -- 每一笔成交价格(交易摘要)(沙币)
     , price01_usd            -- 每一笔成交价格(交易摘要)
     , trade_exchange02       -- 每一笔成交交易所(结算&待结算)
     , quantity02             -- 每一笔成交数量(结算&待结算)
     , price02                -- 每一笔成交价格(结算&待结算)
     , price02_sa             -- 每一笔成交价格(结算&待结算)(沙币)
     , price02_usd            -- 每一笔成交价格(结算&待结算)
     , delivery_method        -- 交收方式
     , reference              -- 参考编号(备用)
     , items                  -- items项目
     , transaction_type       -- 交易类型
     , created_time           -- 创建时间
     , updated_time           -- 更新时间
     , holder_id              -- 股东id
     , product_type           -- 期权产品类型
     , is_va_etf              -- 股票是否VA ETF虚拟货币
     , ds                     -- 分区日期
FROM tmp_sahm_ads.ads_sa_user_profile_trade_success_detail_di_tmp;
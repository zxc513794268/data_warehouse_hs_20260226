-- # 程序名称 : ads_sa_app_einvoice_client_tax_data_redo_di.py
-- # 程序版本 : V1.00
-- # 功能描述 : 沙特金融发票修正
-- # 业务描述 :
-- # 参数描述 :
-- # 执行频率 ：每日
-- # @Author : ouyanglouzhu
-- # @Time   : 2023.04.24
-- 总共依赖8张表
-- dwd(2张):
-- 1:sahm_dwd.dwd_sas_pub_money_exchange_rate_df
-- 2:sahm_dwd.dwd_sas_pub_report_include_biz_code_df
-- dim(2张):
-- 3:sahm_dim.dim_sa_pub_stock_basic_inf_df
-- 4:sahm_dim.dim_sa_app_einvoice_user_redo_di
-- dws(3张):
-- 5:sahm_dws.dws_sas_pty_user_info_df
-- 6:sahm_dws.dws_sas_trd_client_trade_success_detail_di
-- 7:sahm_dws.dws_sas_trd_client_fund_jour_di
-- ads(1张):
-- 8:sahm_ads.ads_sa_app_einvoice_client_tax_data_di
-- # 变更日志 :
-- 20250415
-- 使用inner join dwd_sas_pub_report_include_biz_code_df 进行biz_code过滤
-- # **************************************************************************************************


SET hivevar:v_start_date =${start_date}; -- 使用上一个交易日
SET hivevar:v_end_date =${end_date}; -- 使用上一个交易日
SET hivevar:record_count = 1.0;
SET hivevar:vat_rate = 0.15;

--  汇率
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_exchange_rate;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_exchange_rate STORED AS PARQUET AS
SELECT currency
     , target_currency
     , calculate_method
     , rate_ori
     , markup
     , exchange_rate
     , begin_time
     , end_time
     , start_date
     , end_date
     , balance_log_date
FROM (SELECT currency
           , target_currency
           , calculate_method
           , rate_ori
           , markup
           , exchange_rate
           , begin_time
           , end_time
           , start_date
           , end_date
           , DATE_ADD(start_date, i) AS balance_log_date
      FROM (SELECT currency
                 , target_currency
                 , calculate_method
                 , rate                      AS rate_ori
                 , markup
                 , (rate + markup)           AS exchange_rate
                 , begin_time
                 , end_time
                 , SUBSTR(begin_time, 1, 10) AS start_date
                 , DATE_SUB(end_time, 1)     AS end_date -- 生失效时间是收尾相连的，所以取含头不含尾,结束日期减一
            FROM sahm_dwd.dwd_sas_pub_money_exchange_rate_df
            WHERE target_currency = 'SAR'
              AND calculate_method = 0
              AND type = 4) base
               LATERAL VIEW POSEXPLODE(SPLIT(REPEAT(',', DATEDIFF(base.end_date, base.start_date)),
                                             ',')) idxs AS i, x) t
WHERE balance_log_date >= '${v_start_date}'
  AND balance_log_date <= '${v_end_date}';


--  用户数据
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_user;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_user STORED AS PARQUET AS
SELECT bss_id
     , client_type
     , name
     , english_name
     , default.sahm_decrypt_platform(communication_address) AS communication_address
     , additional_id
     , vat_number
     , default.sahm_decrypt_platform(id_no)                 AS id_no
     , hs_no
     , default.sahm_decrypt_platform(mobile)                AS mobile
     , default.sahm_decrypt_platform(email)                 AS email
FROM sahm_dws.dws_sas_pty_user_info_df
WHERE status != -99;

--  股票信息
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_stock_info;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_stock_info STORED AS PARQUET AS
SELECT exchange_type
     , stock_code
     , stock_name
     , stock_name_sa
     , stock_name_en
     , ds
FROM sahm_dim.dim_sa_pub_stock_basic_inf_df
WHERE ds >= '${v_start_date}'
  AND ds <= '${v_end_date}';

-- 交易数据 correct_flag置为1
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_trade;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_trade STORED AS PARQUET AS
SELECT CONCAT('1-', sequence_no) AS invoice_id
     , '1'                       AS product_type
     , '交易'                    AS product_type_cn
     , 1                         AS correct_flag
     , trd.fund_account          AS fund_account
     , ''                        AS asset_account_code
     , trd.client_id             AS client_id
     , account_owner_id
     , trd.stock_code            AS stock_code
     , trd.stock_name            AS stock_name
     , (CASE
            WHEN trd.entrust_bs IN (1, 3) THEN CONCAT('BUY #', trd.stock_code, ' ',
                                                      NVL(NVL(info.stock_name_en, trd.stock_name), ''))
            WHEN trd.entrust_bs IN (2, 4) THEN CONCAT('SELL #', trd.stock_code, ' ',
                                                      NVL(NVL(info.stock_name_en, trd.stock_name), ''))
        END)                     AS product_name
     , (CASE
            WHEN trd.entrust_bs IN (1, 3) THEN CONCAT('الشراء #', trd.stock_code, ' ',
                                                      NVL(NVL(info.stock_name_sa, trd.stock_name), ''))
            WHEN trd.entrust_bs IN (2, 4) THEN CONCAT('البيع #', trd.stock_code, ' ',
                                                      NVL(NVL(info.stock_name_sa, trd.stock_name), ''))
        END)                     AS product_name_sa
     , ''                        AS stock_id
     , trd.money_type            AS money_type
     , trd.exchange_type         AS exchange_type
     , trd.trade_platform        AS trade_platform
     , ''                        AS invoice_type
     , ''                        AS invoice_serial_number
     , ''                        AS wechat_code
     , ''                        AS buyer_info
     , price                     AS saudi_unit_price_sum           -- 单价
     , ${record_count}           AS record_count
     , price * ${record_count}   AS saudi_unit_price_sum_total     -- 不含税费用
     , ${vat_rate}               AS vat_rate
     , vat                       AS saudi_unit_price_sum_total_vat --增值税
     , 0                         AS all_saudi_unit_price_sum_total
     , 0                         AS all_saudi_unit_price_sum_total_vat
     , 0                         AS all_sum_total_and_all_sum_total_vat
     , trd.ds
FROM (SELECT *
           , (CASE WHEN exchange_type = 'SA' THEN farex WHEN exchange_type = 'P' THEN fare9 END) AS vat
           , (CASE
                  WHEN exchange_type = 'SA' THEN fare0 + fare2 + fare3 + fare4 + fare5
                  WHEN exchange_type = 'P'  THEN
--                 OPTION:期权  对于美市，是除了期权都是正股
                      IF(stock_type = 'OPTION', fare0 + fare1 + fare2 + fare4 + fare5 + fare6 + fare7 + fare8+ farex,
                         fare0 + fare1 + fare2 + fare6 + farex + fare8)
              END
        )                                                                                        AS price
      FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di -- 交易  业务主键是？
      WHERE ds >= '${v_start_date}' --balance_log_date营业日分区
        AND ds <= '${v_end_date}'
        AND status != 7) trd
         LEFT JOIN tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_stock_info info
                   ON trd.stock_code = info.stock_code
                       AND trd.exchange_type = info.exchange_type
                       AND trd.balance_log_date = info.ds;

-- 资金流水  correct_flag置为1
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_jour;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_jour STORED AS PARQUET AS
SELECT transfer_biz_type
     , IF(transfer_biz_type = '502', '转股', flow_name_en)                                          AS product_type_cn                -- 流水类型，业务未使用，开发验证使用
     , CONCAT(transfer_biz_type, '-', id)                                                           AS invoice_id
     , transfer_biz_type                                                                            AS product_type
     , 1                                                                                            AS correct_flag
     , jour.fund_account                                                                            AS fund_account
     , ''                                                                                           AS asset_account_code
     , jour.client_id                                                                               AS client_id
     , jour.account_owner_id
     , jour.stock_code                                                                              AS stock_code
     , jour.stock_name
     , cd.flow_name_en
     , IF(jour.stock_code IS NOT NULL,
          CONCAT(NVL(cd.flow_name_en, ''), ' ( ', jour.stock_code, ' )'), NVL(cd.flow_name_en, '')) AS product_name
     , IF(jour.stock_code IS NOT NULL,
          CONCAT(NVL(cd.flow_name_sa, ''), ' ( ', jour.stock_code, ')'), NVL(cd.flow_name_sa, ''))  AS product_name_sa
     , cd.flow_name_sa                                                                                                                -- 沙文
     , ''                                                                                           AS stock_id
     , jour.money_type                                                                              AS money_type
     , `if`(transfer_biz_type = '502',
            (CASE
                 WHEN jour.market = 'S' THEN 'SA'
                 WHEN jour.market = 'P' THEN market
             END),
            jour.exchange_type)                                                                     AS exchange_type
     , ''                                                                                           AS trade_platform
     , ''                                                                                           AS invoice_type
     , ''                                                                                           AS invoice_serial_number
     , ''                                                                                           AS wechat_code

     , ''                                                                                           AS buyer_info
     , price                                                                                        AS saudi_unit_price_sum           --单价
     , ${record_count}                                                                              AS record_count
     , price * ${record_count}                                                                      AS saudi_unit_price_sum_total     -- 不含税费用
     , ${vat_rate}                                                                                  AS vat_rate                       -- 增值税税率
     , vat                                                                                          AS saudi_unit_price_sum_total_vat -- 增值税
     , 0                                                                                            AS all_saudi_unit_price_sum_total
     , 0                                                                                            AS all_saudi_unit_price_sum_total_vat
     , 0                                                                                            AS all_sum_total_and_all_sum_total_vat
     , jour.ds
FROM (SELECT *
           , GET_JSON_OBJECT(remark, '$.market')                                                                          AS market
           , GET_JSON_OBJECT(remark, '$.marginContractId')                                                                AS margin_contract_id
           , IF((transfer_biz_type = '522' AND other_biz_code = '0604005')
                    OR (transfer_biz_type = '524' AND other_biz_code = '0605005') OR
                transfer_biz_type IN ('559', '553', '557', '561', '571', '573'), -ABS(occur_balance), ABS(occur_balance)) AS vat   --增值税
           , IF((transfer_biz_type = '522' AND other_biz_code = '0604005')
                    OR (transfer_biz_type = '524' AND other_biz_code = '0605005') OR
                transfer_biz_type IN ('559', '553', '557', '561', '571', '573'), -ABS(occur_balance) / ${vat_rate},
                ABS(occur_balance) / ${vat_rate})                                                                         AS price --单价
      FROM sahm_dws.dws_sas_trd_client_fund_jour_di -- fund 501：合约 balance_log_date营业日分区
      WHERE ds >= '${v_start_date}'
        AND ds <= '${v_end_date}'
        AND status != 7
-- 501：合约 502：转股 20231025 没有 transfer_biz_type=501了 20241210 新增'526','559','538','551','553','555','557','561','567','569','571','573','105'
        ) jour
         inner JOIN (SELECT biz_code
                         , MAX_BY(report_no, id)
                         , MAX_BY(english_name, id) AS flow_name_en
                         , MAX_BY(name_gccs, id)    AS flow_name_sa -- 沙文
                    FROM sahm_dwd.dwd_sas_pub_report_include_biz_code_df
                    WHERE status != -99
                      AND report_no = 6666
                    GROUP BY biz_code) cd --code
                   ON jour.transfer_biz_type = cd.biz_code;
-- 交易及流水数据union
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_trade_jour_union;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_trade_jour_union STORED AS PARQUET AS
SELECT invoice_id
     , product_type
     , product_type_cn
     , correct_flag
     , fund_account
     , asset_account_code
     , client_id
     , account_owner_id
     , stock_code
     , stock_name
     , product_name
     , product_name_sa
     , stock_id
     , money_type
     , exchange_type
     , trade_platform
     , invoice_type
     , invoice_serial_number
     , wechat_code
     , buyer_info
     , saudi_unit_price_sum
     , record_count
     , saudi_unit_price_sum_total
     , vat_rate
     , saudi_unit_price_sum_total_vat
     , all_saudi_unit_price_sum_total
     , all_saudi_unit_price_sum_total_vat
     , all_sum_total_and_all_sum_total_vat
     , ds
FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_trade
UNION ALL
SELECT invoice_id
     , product_type
     , product_type_cn
     , correct_flag
     , fund_account
     , asset_account_code
     , client_id
     , account_owner_id
     , stock_code
     , stock_name
     , product_name
     , product_name_sa
     , stock_id
     , money_type
     , exchange_type
     , trade_platform
     , invoice_type
     , invoice_serial_number
     , wechat_code
     , buyer_info
     , saudi_unit_price_sum
     , record_count
     , saudi_unit_price_sum_total
     , vat_rate
     , saudi_unit_price_sum_total_vat
     , all_saudi_unit_price_sum_total
     , all_saudi_unit_price_sum_total_vat
     , all_sum_total_and_all_sum_total_vat
     , ds
FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_jour;

-- 发票数据-临时表  关联用户数据及汇率转换
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_refresh;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_refresh STORED AS PARQUET AS
SELECT base.invoice_id
     , base.product_type
     , base.product_type_cn
     , base.correct_flag
     , base.fund_account
     , base.asset_account_code
     , base.client_id
     , usr.bss_id                                                            AS account_owner_id
     , base.ds                                                               AS invoice_date
     , base.stock_code
     , base.stock_name
     , base.product_name
     , base.product_name_sa
     , base.stock_id
     , 'SAR'                                                                 AS money_type
     , base.exchange_type
     , base.trade_platform
     , usr.client_type                                                       AS invoice_type
     , base.invoice_serial_number
     , base.wechat_code
     , ''                                                                    AS seller_info
     , 'شركة سهم كابيتال المالية'                                            AS vcfc_name
     , '13519,الرياض،العقيق،وادي ابراد'                                      AS vcfc_address
     , '311272321100003'                                                     AS seller_vat_number
     , '1010774084'                                                          AS seller_vat_cr
     , '+966 920007889'                                                      AS seller_mobile
     , 'customer@mail.alsahm.com'                                            AS seller_email
     , base.buyer_info
     , usr.name                                                              AS buyer_name
     , usr.english_name                                                      AS buyer_name_en
     , usr.communication_address                                             AS buyer_address
     , usr.additional_id                                                     AS buyer_vat_cr
     , usr.vat_number                                                        AS buyer_vat_number
     , usr.id_no                                                             AS buyer_id_no
     , usr.hs_no                                                             AS buyer_hs_no
     , usr.mobile                                                            AS buyer_mobile
     , usr.email                                                             AS buyer_email

     , rt.exchange_rate
     , ROUND(base.saudi_unit_price_sum * rt.exchange_rate, 4)                AS saudi_unit_price_sum -- 单价保留4位小数
     , base.record_count
     , ROUND(base.saudi_unit_price_sum_total * rt.exchange_rate, 2)          AS saudi_unit_price_sum_total
     , base.vat_rate
     , ROUND(if(money_type!='SAR',ROUND(base.saudi_unit_price_sum_total * rt.exchange_rate, 2)*0.15,base.saudi_unit_price_sum_total_vat), 2)      AS saudi_unit_price_sum_total_vat
     , ROUND(base.saudi_unit_price_sum_total * rt.exchange_rate, 2) + ROUND(if(money_type!='SAR',ROUND(base.saudi_unit_price_sum_total * rt.exchange_rate, 2)*0.15,base.saudi_unit_price_sum_total_vat), 2)
                                                                                                                                                 AS saudi_unit_sum_total_and_sum_total_vat
     , ROUND(base.all_saudi_unit_price_sum_total * rt.exchange_rate, 2)      AS all_saudi_unit_price_sum_total
     , ROUND(base.all_saudi_unit_price_sum_total_vat * rt.exchange_rate, 2)  AS all_saudi_unit_price_sum_total_vat
     , ROUND(base.all_sum_total_and_all_sum_total_vat * rt.exchange_rate, 2) AS all_sum_total_and_all_sum_total_vat
     , CURRENT_TIMESTAMP()                                                   AS load_data_time
     , ds
FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_trade_jour_union base
         JOIN tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_user usr
              ON base.account_owner_id = usr.bss_id
         JOIN (SELECT balance_log_date
                    , currency
                    , exchange_rate
               FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_exchange_rate
               --UNION ALL
               UNION
               SELECT balance_log_date
                    , 'SAR' AS currency
                    , 1.0   AS exchange_rate
               FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_exchange_rate) rt
              ON base.ds = rt.balance_log_date
                  AND base.money_type = rt.currency
;

-- 需要纠正的用户，关联用户表，获取用户姓名等信息
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_redo_user_tmp001;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_redo_user_tmp001 STORED AS PARQUET AS
SELECT fix.bss_id                                               AS account_owner_id
     , usr.client_type                                          AS invoice_type
     , usr.name                                                 AS buyer_name
     , usr.communication_address                                AS buyer_address_encrypt
     , usr.additional_id
     , vat_number
     , default.sahm_decrypt_platform(usr.communication_address) AS buyer_address
     , ds
FROM (SELECT DISTINCT bss_id
                    , ds
      FROM sahm_dim.dim_sa_app_einvoice_user_redo_di
      WHERE ds >= '${v_start_date}'
        AND ds <= '${v_end_date}') fix
         LEFT JOIN (SELECT bss_id
                         , client_type
                         , name
                         , communication_address
                         , additional_id
                         , vat_number
                         , created_time
                         , updated_time
                    FROM sahm_dws.dws_sas_pty_user_info_df
                    WHERE status != -99) usr
                   ON fix.bss_id = usr.bss_id;

-- 需纠正用户对应的正确数据
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_redo_user_correct;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_redo_user_correct STORED AS PARQUET AS
SELECT rf.invoice_id                             -- 发票流水id（产品类型-id）
     , rf.correct_flag                           -- 发票纠正标识,1：是纠正发票数据,0：不是纠正发票数据
     , rf.product_type                           -- 产品类型 1：交易，2：合约，3：转股
     , rf.product_type_cn                        -- 产品类型名称：交易、合约、转股
     , rf.fund_account                           -- 资产账户id
     , rf.asset_account_code                     -- 资产账户编号
     , rf.client_id                              -- 客户账户(去首位)
     , rf.account_owner_id                       -- 客户账户
     , rf.invoice_date                           -- 营业日（yyyy-MM-dd）
     , rf.stock_code                             -- 股票编码
     , rf.stock_name                             -- 股票名称
     , rf.product_name                           -- 产品名称(英文)
     , rf.product_name_sa                        -- 产品名称(沙文)
     , rf.stock_id                               -- 股票id
     , rf.money_type                             -- 币种
     , rf.exchange_type                          -- 市场
     , rf.trade_platform                         -- 交易平台
     , rf.invoice_type                           -- 发票类型
     , rf.invoice_serial_number                  -- 发票序列号
     , rf.wechat_code                            -- 二维码地址,不提供
     , rf.seller_info                            -- 卖家信息
     , rf.vcfc_name                              -- vcfc的公司名称
     , rf.vcfc_address                           -- vcfc的公司地址
     , rf.seller_vat_number                      -- buyer vat number固定值:311272321100003
     , rf.seller_vat_cr                          -- seller vat cr固定值:1010774084
     , rf.seller_mobile                          -- 卖家电话，固定值：+966 920007889
     , rf.seller_email                           -- 卖家邮箱，固定值：customer@mail.alsahm.com
     , rf.buyer_info                             -- 买家信息
     , rf.buyer_name                             -- 买家姓名
     , rf.buyer_name_en
     , rf.buyer_address                          -- 买家地址（已解密）
     , rf.buyer_vat_cr                           -- 机构买家Additional Id
     , rf.buyer_vat_number                       -- 机构买家增值税号码
     , rf.buyer_id_no                            -- 买家身份证号码
     , rf.buyer_hs_no                            -- 买家华盛号
     , rf.buyer_mobile                           -- 买家手机号
     , rf.buyer_email                            -- 买家邮箱
     , rf.saudi_unit_price_sum                   -- 单价
     , rf.record_count                           -- 数量 默认1.0
     , rf.saudi_unit_price_sum_total             -- 不含税费用
     , rf.vat_rate                               -- 增值税税率 默认15% 书写格式为%15
     , rf.saudi_unit_price_sum_total_vat         -- 增值税
     , rf.saudi_unit_sum_total_and_sum_total_vat -- 含税费用
     , rf.all_saudi_unit_price_sum_total         -- 不含税费用（所有记录）当前固定值：0
     , rf.all_saudi_unit_price_sum_total_vat     -- 增值税（所有记录）当前固定值：0
     , rf.all_sum_total_and_all_sum_total_vat    -- 含税费用（所有记录）当前固定值：0
     , rf.ds                                     -- 营业日分区
FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_refresh rf -- refresh 刷新上个沙股交易日数据
         JOIN tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_redo_user_tmp001 usr
              ON rf.account_owner_id = usr.account_owner_id
                  AND rf.ds = usr.ds
;

-- 历史数据中只保留不需要修正的用户发票数据
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_hst_clean;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_hst_clean STORED AS PARQUET AS
SELECT hst.invoice_id                             -- 发票流水id（产品类型-id）
     , hst.correct_flag                           -- 发票纠正标识,1：是纠正发票数据,0：不是纠正发票数据
     , hst.product_type                           -- 产品类型 1：交易，2：合约，3：转股
     , hst.product_type_cn                        -- 产品类型名称：交易、合约、转股
     , hst.fund_account                           -- 资产账户id
     , hst.asset_account_code                     -- 资产账户编号
     , hst.client_id                              -- 客户账户(去首位)
     , hst.account_owner_id                       -- 客户账户
     , hst.invoice_date                           -- 营业日（yyyy-MM-dd）
     , hst.stock_code                             -- 股票编码
     , hst.stock_name                             -- 股票名称
     , hst.product_name                           -- 产品名称(英文)
     , hst.product_name_sa                        -- 产品名称(沙文)
     , hst.stock_id                               -- 股票id
     , hst.money_type                             -- 币种
     , hst.exchange_type                          -- 市场
     , hst.trade_platform                         -- 交易平台
     , hst.invoice_type                           -- 发票类型
     , hst.invoice_serial_number                  -- 发票序列号
     , hst.wechat_code                            -- 二维码地址,不提供
     , hst.seller_info                            -- 卖家信息
     , hst.vcfc_name                              -- vcfc的公司名称
     , hst.vcfc_address                           -- vcfc的公司地址
     , hst.seller_vat_number                      -- buyer vat number固定值:311272321100003
     , hst.seller_vat_cr                          -- seller vat cr固定值:1010774084
     , hst.seller_mobile                          -- 卖家电话，固定值：+966 920007889
     , hst.seller_email                           -- 卖家邮箱，固定值：customer@mail.alsahm.com
     , hst.buyer_info                             -- 买家信息
     , hst.buyer_name                             -- 买家姓名
     , hst.buyer_name_en
     , hst.buyer_address                          -- 买家地址（已解密）
     , hst.buyer_vat_cr                           -- 机构买家Additional Id
     , hst.buyer_vat_number                       -- 机构买家增值税号码
     , hst.buyer_id_no                            -- 买家身份证号码
     , hst.buyer_hs_no                            -- 买家华盛号
     , hst.buyer_mobile                           -- 买家手机号
     , hst.buyer_email                            -- 买家邮箱
     , hst.saudi_unit_price_sum                   -- 单价
     , hst.record_count                           -- 数量 默认1.0
     , hst.saudi_unit_price_sum_total             -- 不含税费用
     , hst.vat_rate                               -- 增值税税率 默认15% 书写格式为%15
     , hst.saudi_unit_price_sum_total_vat         -- 增值税
     , hst.saudi_unit_sum_total_and_sum_total_vat -- 含税费用
     , hst.all_saudi_unit_price_sum_total         -- 不含税费用（所有记录）当前固定值：0
     , hst.all_saudi_unit_price_sum_total_vat     -- 增值税（所有记录）当前固定值：0
     , hst.all_sum_total_and_all_sum_total_vat    -- 含税费用（所有记录）当前固定值：0
     , hst.ds                                     -- 营业日分区
FROM sahm_ads.ads_sa_app_einvoice_client_tax_data_di hst
         LEFT JOIN tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_redo_user_tmp001 fix
                   ON hst.account_owner_id = fix.account_owner_id
                       AND hst.ds = fix.ds
-- 历史数据中只保留不需要修正的用户发票数据
WHERE hst.ds >= '${v_start_date}'
  AND hst.ds <= '${v_end_date}'
  AND fix.account_owner_id IS NULL;


-- 历史数据剔除后与修正用户对应数据union
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp STORED AS PARQUET AS
SELECT invoice_id                              -- 发票流水id（产品类型-id）
     , correct_flag                            -- 发票纠正标识,1：是纠正发票数据,0：不是纠正发票数据
     , product_type                            -- 产品类型 1：交易，2：合约，3：转股
     , product_type_cn                         -- 产品类型名称：交易、合约、转股
     , fund_account                            -- 资产账户id
     , asset_account_code                      -- 资产账户编号
     , client_id                               -- 客户账户(去首位)
     , account_owner_id                        -- 客户账户
     , invoice_date                            -- 营业日（yyyy-MM-dd）
     , stock_code                              -- 股票编码
     , stock_name                              -- 股票名称
     , product_name                            -- 产品名称(英文)
     , product_name_sa                         -- 产品名称(沙文)
     , stock_id                                -- 股票id
     , money_type                              -- 币种
     , exchange_type                           -- 市场
     , trade_platform                          -- 交易平台
     , invoice_type                            -- 发票类型
     , invoice_serial_number                   -- 发票序列号
     , wechat_code                             -- 二维码地址,不提供
     , seller_info                             -- 卖家信息
     , vcfc_name                               -- vcfc的公司名称
     , vcfc_address                            -- vcfc的公司地址
     , seller_vat_number                       -- buyer vat number固定值:311272321100003
     , seller_vat_cr                           -- seller vat cr固定值:1010774084
     , seller_mobile                           -- 卖家电话，固定值：+966 920007889
     , seller_email                            -- 卖家邮箱，固定值：customer@mail.alsahm.com
     , buyer_info                              -- 买家信息
     , buyer_name                              -- 买家姓名
     , buyer_name_en
     , buyer_address                           -- 买家地址（已解密）
     , buyer_vat_cr                            -- 机构买家Additional Id
     , buyer_vat_number                        -- 机构买家增值税号码
     , buyer_id_no                             -- 买家身份证号码
     , buyer_hs_no                             -- 买家华盛号
     , buyer_mobile                            -- 买家手机号
     , buyer_email                             -- 买家邮箱
     , saudi_unit_price_sum                    -- 单价
     , record_count                            -- 数量 默认1.0
     , saudi_unit_price_sum_total              -- 不含税费用
     , vat_rate                                -- 增值税税率 默认15% 书写格式为%15
     , saudi_unit_price_sum_total_vat          -- 增值税
     , saudi_unit_sum_total_and_sum_total_vat  -- 含税费用
     , all_saudi_unit_price_sum_total          -- 不含税费用（所有记录）当前固定值：0
     , all_saudi_unit_price_sum_total_vat      -- 增值税（所有记录）当前固定值：0
     , all_sum_total_and_all_sum_total_vat     -- 含税费用（所有记录）当前固定值：0
     , `current_timestamp`() AS load_data_time -- 数据写入hive表时间
     , ds                                      -- 营业日分区
FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_hst_clean hst
WHERE saudi_unit_price_sum_total_vat != 0
UNION ALL
SELECT invoice_id                              -- 发票流水id（产品类型-id）
     , correct_flag                            -- 发票纠正标识,1：是纠正发票数据,0：不是纠正发票数据
     , product_type                            -- 产品类型 1：交易，2：合约，3：转股
     , product_type_cn                         -- 产品类型名称：交易、合约、转股
     , fund_account                            -- 资产账户id
     , asset_account_code                      -- 资产账户编号
     , client_id                               -- 客户账户(去首位)
     , account_owner_id                        -- 客户账户
     , invoice_date                            -- 营业日（yyyy-MM-dd）
     , stock_code                              -- 股票编码
     , stock_name                              -- 股票名称
     , product_name                            -- 产品名称(英文)
     , product_name_sa                         -- 产品名称(沙文)
     , stock_id                                -- 股票id
     , money_type                              -- 币种
     , exchange_type                           -- 市场
     , trade_platform                          -- 交易平台
     , invoice_type                            -- 发票类型
     , invoice_serial_number                   -- 发票序列号
     , wechat_code                             -- 二维码地址,不提供
     , seller_info                             -- 卖家信息
     , vcfc_name                               -- vcfc的公司名称
     , vcfc_address                            -- vcfc的公司地址
     , seller_vat_number                       -- buyer vat number固定值:311272321100003
     , seller_vat_cr                           -- seller vat cr固定值:1010774084
     , seller_mobile                           -- 卖家电话，固定值：+966 920007889
     , seller_email                            -- 卖家邮箱，固定值：customer@mail.alsahm.com
     , buyer_info                              -- 买家信息
     , buyer_name                              -- 买家姓名
     , buyer_name_en
     , buyer_address                           -- 买家地址（已解密）
     , buyer_vat_cr                            -- 机构买家Additional Id
     , buyer_vat_number                        -- 机构买家增值税号码
     , buyer_id_no                             -- 买家身份证号码
     , buyer_hs_no                             -- 买家华盛号
     , buyer_mobile                            -- 买家手机号
     , buyer_email                             -- 买家邮箱
     , saudi_unit_price_sum                    -- 单价
     , record_count                            -- 数量 默认1.0
     , saudi_unit_price_sum_total              -- 不含税费用
     , vat_rate                                -- 增值税税率 默认15% 书写格式为%15
     , saudi_unit_price_sum_total_vat          -- 增值税
     , saudi_unit_sum_total_and_sum_total_vat  -- 含税费用
     , all_saudi_unit_price_sum_total          -- 不含税费用（所有记录）当前固定值：0
     , all_saudi_unit_price_sum_total_vat      -- 增值税（所有记录）当前固定值：0
     , all_sum_total_and_all_sum_total_vat     -- 含税费用（所有记录）当前固定值：0
     , `current_timestamp`() AS load_data_time -- 数据写入hive表时间
     , ds                                      -- 营业日分区
FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp_redo_user_correct
WHERE saudi_unit_price_sum_total_vat != 0;

-- 修正后所有用户数据写入redo正式表
INSERT OVERWRITE TABLE sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di PARTITION (ds)
SELECT invoice_id                             -- 发票流水id（产品类型-id）
     , correct_flag                           -- 发票纠正标识,1：是纠正发票数据,0：不是纠正发票数据
     , product_type                           -- 产品类型 1：交易，2：合约，3：转股
     , product_type_cn                        -- 产品类型名称：交易、合约、转股
     , fund_account                           -- 资产账户id
     , asset_account_code                     -- 资产账户编号
     , client_id                              -- 客户账户(去首位)
     , account_owner_id                       -- 客户账户
     , invoice_date                           -- 营业日（yyyy-MM-dd）
     , stock_code                             -- 股票编码
     , stock_name                             -- 股票名称
     , product_name                           -- 产品名称(英文)
     , product_name_sa                        -- 产品名称(沙文)
     , stock_id                               -- 股票id
     , money_type                             -- 币种
     , exchange_type                          -- 市场
     , trade_platform                         -- 交易平台
     , invoice_type                           -- 发票类型
     , invoice_serial_number                  -- 发票序列号
     , wechat_code                            -- 二维码地址,不提供
     , seller_info                            -- 卖家信息
     , vcfc_name                              -- vcfc的公司名称
     , vcfc_address                           -- vcfc的公司地址
     , seller_vat_number                      -- buyer vat number固定值:311272321100003
     , seller_vat_cr                          -- seller vat cr固定值:1010774084
     , seller_mobile                          -- 卖家电话，固定值：+966 920007889
     , seller_email                           -- 卖家邮箱，固定值：customer@mail.alsahm.com
     , buyer_info                             -- 买家信息
     , buyer_name                             -- 买家姓名（沙文）
     , buyer_name_en                          -- 买家姓名(英文)
     , buyer_address                          -- 买家地址（已解密）
     , buyer_vat_cr                           -- 机构买家Additional Id
     , buyer_vat_number                       -- 机构买家增值税号码
     , buyer_id_no                            -- 买家身份证号码
     , buyer_hs_no                            -- 买家华盛号
     , buyer_mobile                           -- 买家手机号
     , buyer_email                            -- 买家邮箱
     , saudi_unit_price_sum                   -- 单价
     , record_count                           -- 数量 默认1.0
     , saudi_unit_price_sum_total             -- 不含税费用
     , vat_rate                               -- 增值税税率 默认15% 书写格式为%15
     , saudi_unit_price_sum_total_vat         -- 增值税
     , saudi_unit_sum_total_and_sum_total_vat -- 含税费用
     , all_saudi_unit_price_sum_total         -- 不含税费用（所有记录）当前固定值：0
     , all_saudi_unit_price_sum_total_vat     -- 增值税（所有记录）当前固定值：0
     , all_sum_total_and_all_sum_total_vat    -- 含税费用（所有记录）当前固定值：0
     , load_data_time                         -- 数据写入hive表时间
     , ds                                     -- 营业日分区
FROM tmp_sahm_ads.ads_sa_app_einvoice_client_tax_data_redo_di_tmp;
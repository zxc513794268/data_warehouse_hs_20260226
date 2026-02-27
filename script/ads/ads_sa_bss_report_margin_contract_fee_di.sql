-- 总共依赖2张表
-- dws(2张):
-- 1:sahm_dws.dws_sas_ast_client_margin_contract_fee_di
-- 2:sahm_dws.dws_sas_pty_user_info_df

DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_bss_report_margin_contract_fee_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_bss_report_margin_contract_fee_di_tmp STORED AS PARQUET AS
SELECT account_owner_id                                                                                                                           -- bss客户id
     , fund_account                                                                                                                               -- 资金号
     , usr.english_name                                                                                                    AS client_name         -- 客户姓名
     , (CASE
            WHEN margin_type = 1 THEN 'Free Margin'
            WHEN margin_type = 2 THEN 'Murabaha'
            WHEN margin_type = 3 THEN 'Free Margin Trading'
        END)                                                                                                               AS margin_type
     , IF(margin_type = 2, (CASE
                                WHEN mura_type = 1 THEN 'Finance'
                                WHEN mura_type = 2 THEN 'Ticket'
                            END), NULL)                                                                                    AS mura_type
     , margin_contract_id                                                                                                                         -- 融资合约号
     , (CASE margin_status
            WHEN 1 THEN 'Create'
            WHEN 2 THEN 'Normal'
            WHEN 3 THEN 'Frozen'
            WHEN 4 THEN 'Closed(Reviewed and waiting to take effect)'
            WHEN 5 THEN 'Closed'
            WHEN 6 THEN 'Expired'
            WHEN 7 THEN 'Terminated'
            WHEN 8 THEN 'Closing Under Reivew'
                   ELSE ''
        END)                                                                                                               AS margin_status       -- 融资状态
     , (CASE pay_type WHEN 1 THEN 'MONTHLY PAYMENT' WHEN 2 THEN 'DUE PAYMENT' WHEN 3 THEN 'ONE TIME PAYMENT' ELSE '' END)  AS pay_type            -- 付款方式
     , margin_start_date                                                                                                                          -- 合约开始日期
     , margin_end_date                                                                                                                            -- 合约结束日期
     , REPLACE(margin_rescind_date, '-', '')                                                                               AS margin_rescind_date -- 合约实际结束日期
     , (CASE money_type WHEN 1 THEN 'CNY' WHEN 2 THEN 'HKD' WHEN 4 THEN 'USD' WHEN 32 THEN 'SAR' ELSE '' END)              AS money_type
     , mura_original_stock_code                                                                                                                   -- murabaha 原始股票代码
     , order_info
--     [{"id":2500520,"stock_code":"2010","stock_name":"SABIC","success_quantity_share":0E-9,"success_amount":0E-9}]
     , CONCAT_WS(',', ARRAY_DISTINCT(TRANSFORM(order_info, x -> GET_JSON_OBJECT(x, '$.stock_name'))))                      AS stock_name          -- 股票名称
     , AGGREGATE(TRANSFORM(order_info, x -> CAST(GET_JSON_OBJECT(x, '$.success_quantity_share') AS DECIMAL(32, 9))), CAST(0 AS DECIMAL(32, 9)),
                                                                                                                     (acc, value) -> CAST (acc +
                                                                                                                      value AS DECIMAL (32,
                                                                                                                      9))) AS stock_quantity      -- murabaha借券模式下股票数量
     , AGGREGATE(TRANSFORM(order_info, x -> CAST(GET_JSON_OBJECT(x, '$.success_amount') AS DECIMAL(32, 9))), CAST(0 AS DECIMAL(32, 9)),
                                                                                                             (acc, value) -> CAST (acc + value AS
                                                                                                              DECIMAL (32,
                                                                                                              9)))         AS trade_amount        -- murabaha借券模式下交易金额
     , margin_trade_limit                                                                                                  AS principal_amount    -- 融资借款额
     , fee_amount                                                                                                                                 -- 合约月费
     , vat_fee_amount                                                                                                                             -- 合约月费-VAT
     , mura_management_fee                                                                                                                        -- murabaha manage 费用
     , mura_management_fee_vat                                                                                                                    -- murabaha manage vat 费用
     , mura_profit_interest_fee                                                                                                                   -- murabaha profit interest 费用
     , mura_profit_interest_fee_vat                                                                                                               -- murabaha profit interest vat 费用
     , `current_timestamp`()                                                                                               AS created_time
     , ds                                                                                                                                         -- 分区日期
FROM sahm_dws.dws_sas_ast_client_margin_contract_fee_di ctt
         LEFT JOIN sahm_dws.dws_sas_pty_user_info_df usr
                   ON ctt.member_id = usr.member_id
WHERE ds >= '${start_date}'
  AND ds <= '${end_date}'
;
INSERT OVERWRITE TABLE sahm_ads.ads_sa_bss_report_margin_contract_fee_di PARTITION (ds)
SELECT account_owner_id             -- bss客户id
     , fund_account                 -- 资金号
     , client_name                  -- 客户姓名
     , margin_type                  -- 融资类型(Free Margin,Murabaha,Free Margin Trading)
     , mura_type                    -- murabaha类型（借券额度:Finance/借券:Ticket）
     , margin_contract_id           -- 融资合约号
     , margin_status                -- 融资状态,括号中依次为code、中文描述、英文描述； PRE_NORMAL(1,"创建","Create"), NORMAL(2,"正常","Normal"), FROZEN(3,"已冻结","Frozen"), PRE_CLOSED(4,"待关闭（通过CRM审核，待日切后关闭）","Closed(Reviewed and waiting to take effect)"), CLOSED(5, "已关闭","Closed"), OVERDUE(6,"已过期","Expired"), ABORT(7,"终止","Terminated"), APPLY_CLOSED(8,"关闭审核中","Closing Under Reivew") ;
     , pay_type                     -- 付款方式,MONTHLY PAYMENT(1: "月付"), DUE PAYMENT(2: "到期付"), ONE TIME PAYMENT(3: "一次性现付")
     , margin_start_date            -- 合约开始日期,格式：yyyMMdd
     , margin_end_date              -- 合约结束日期,格式：yyyMMdd
     , margin_rescind_date          -- 合约实际结束日期,格式：yyyMMdd
     , money_type                   -- 币种
     , mura_original_stock_code     -- murabaha 原始股票代码
     , stock_name                   -- 股票名称
     , stock_quantity               -- murabaha借券模式下股票数量
     , trade_amount                 -- murabaha借券模式下交易金额
     , principal_amount             -- 融资借款额
     , fee_amount                   -- 合约月费
     , vat_fee_amount               -- 合约月费-VAT
     , mura_management_fee          -- murabaha manage 费用
     , mura_management_fee_vat      -- murabaha manage vat 费用
     , mura_profit_interest_fee     -- murabaha profit interest 费用
     , mura_profit_interest_fee_vat -- murabaha profit interest vat 费用
     , created_time                 -- hive表数据写入时间
     , ds                           -- 分区日期
FROM tmp_sahm_ads.ads_sa_bss_report_margin_contract_fee_di_tmp;



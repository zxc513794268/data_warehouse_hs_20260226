--@author:   junpeng.quan
--@time:     2024/8/29 11:31
--@version:  1.0.0
--@desc:     dws融资合约数据模型
--@modify:

SET hivevar:execution_date=${end_date};

-- 融资合约扣款信息

DROP VIEW IF EXISTS margin_contract_fee;

CREATE TEMPORARY VIEW margin_contract_fee AS
SELECT mcfl.id
     , mcfl.margin_contract_id
     , mcfl.used_days
     , mcfl.charging_days
     , mcfl.fee_amount
     , mcfl.vat_fee_amount
     , mcfl.charge_time
     , mcfl.charge_status
     , mcfl.deduct_fee_date
FROM (
         SELECT id
              , margin_contract_id
              , used_days
              , charging_days   -- 计费天数
              , fee_amount      -- 费用
              , vat_fee_amount  -- vat费用
              , charge_time     -- 扣款时间
              , charge_status   -- 扣款状态
              , deduct_fee_date -- 扣费时间
         FROM sahm_dwd.dwd_sas_agt_margin_contract_fee_log_di
         WHERE ds = '${execution_date}'
     ) mcfl
INNER JOIN (
               SELECT GET_JSON_OBJECT(features, '$.fromSourceId')     AS from_source_id
                    , GET_JSON_OBJECT(features, '$.marginContractId') AS margin_contract_id
               FROM sahm_dwd.dwd_sas_trd_money_account_balance_log_di
               WHERE ds = '${execution_date}'
                 AND transfer_biz_type = 501 -- 融资合约扣款
           ) mabl
ON mcfl.margin_contract_id = mabl.margin_contract_id AND mcfl.id = mabl.from_source_id;


-- 融资合约相关信息关联

DROP VIEW IF EXISTS margin_contract_detail;

CREATE TEMPORARY VIEW margin_contract_detail AS
SELECT mc.id  AS margin_contract_id
     , mc.account_owner_id
     , mc.client_id
     , cfa.member_id
     , mc.fund_account
     , mc.margin_type
     , mc.margin_status
     , mc.money_type
     , mc.margin_trade_limit
     , mc.exempt_commission_flag
     , mc.pay_type
     , mc.fee_amount
     , mc.vat_fee_amount
     , mc.stock_margin_amount
     , mc.cash_margin_amount
     , mc.margin_start_date
     , mc.margin_end_date
     , mc.margin_rescind_date  -- 合约解除日期
     , mc.next_deduct_fee_date -- 下个扣费日
     , mc.fee_paid             -- 费用累计已付
     , mc.vat_fee_paid         -- vat累计已付
     , mc.total_accrual_amount -- 总计提金额
     , mcf.id AS margin_contract_feelog_id
     , mcf.used_days
     , mcf.charging_days
     , mcf.charge_time
     , mcf.charge_status
     , mcf.deduct_fee_date
     , mc.natural_start_time
     , mc.natural_end_time
     , mc.trade_start_date
     , mc.trade_end_date
     , mc.close_reason_desc
     , mc.mura_management_fee
     , mc.mura_management_fee_vat
     , mc.mura_profit_interest_fee
     , mc.mura_profit_interest_fee_vat
     , mc.mura_type
     , mc.mura_original_stock_code
     , mc.mura_max_allow_price
     , mc.facade_margin_flag
     , mc.close_reason_code
     , mc.special_margin_account_flag
     , sto.order_info
FROM ( -- 融资合约表
         SELECT id
              , account_owner_id
              , SUBSTR(account_owner_id, 2, 8) AS client_id
              , base_money_account_id          AS fund_account
              , margin_type                  -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
              , margin_status                -- 融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)
              , money_type
              , margin_trade_limit           -- 融资交易额度
              , exempt_commission_flag       -- 免佣标记 仅佣金
              , pay_type                     -- 付款方式
              , fee_amount                   -- 费用
              , vat_fee_amount               -- vat费用
              , stock_margin_amount          -- 股票融资额度
              , cash_margin_amount           -- 现金融资额度
              , margin_start_date            -- 合约开始日期
              , margin_end_date              -- 合约结束日期
              , margin_rescind_date          -- 合约解除日期
              , next_deduct_fee_date         -- 下个扣费日
              , fee_paid                     -- 费用累计已付
              , vat_fee_paid                 -- vat累计已付
              , total_accrual_amount         -- 总计提金额
              , natural_start_time           -- 生效自然时间
              , natural_end_time             -- 关闭自然时间
              , trade_start_date             -- 生效交易日
              , trade_end_date               -- 关闭交易日
              , close_reason_desc            -- 关闭原因描述
              , mura_management_fee          -- murabaha manage费用
              , mura_management_fee_vat      -- murabaha manage vat 费用
              , mura_profit_interest_fee     -- murabaha profit interest费用
              , mura_profit_interest_fee_vat -- murabaha profit interest vat费用
              , mura_type                    -- murabaha 借券额度/借券
              , mura_original_stock_code     -- murabaha 原始股票代码
              , mura_max_allow_price         -- murabaha 客户愿意接收最高价格
              , facade_margin_flag           -- 伪融资标识
              , close_reason_code            -- 关闭原因编码
              , special_margin_account_flag  -- 是否孖展业务专用资金账户标记:0-是(默认),1-否
         FROM sahm_dwd.dwd_sas_agt_margin_contract_di
         WHERE ds = '${execution_date}'
         and delete_flag = 1 -- 未删除
     ) mc
LEFT JOIN margin_contract_fee mcf
ON mc.id = mcf.margin_contract_id
LEFT JOIN (
              SELECT member_id
                   , fund_account
              FROM sahm_dwd.dwd_sas_acc_customer_fund_account_df
              WHERE status = 1 -- 正常
          ) cfa
ON mc.fund_account = cfa.fund_account
LEFT JOIN (
              SELECT attr.contract_no
                   , IF(SIZE(COLLECT_LIST(order_detail)) <> 0, COLLECT_LIST(to_json(order_detail)), NULL) AS order_info
              FROM (
                       SELECT contract_no
                            , order_id
                       FROM sahm_dwd.dwd_sas_agt_auto_trade_task_relation_di
                       WHERE ds = '${execution_date}'
                         AND is_deleted = 0
                   ) attr
              LEFT JOIN (
                            SELECT id
                                 , STRUCT(id, stock_code, stock_name, success_quantity_share,
                                          success_amount) AS order_detail
                            FROM sahm_dwd.dwd_sas_trd_stock_trade_order_df
                            WHERE SUBSTR(create_time_utc, 1, 10) <= '${execution_date}'
                              AND order_status <> -99
                        ) sto
              ON attr.order_id = sto.id
              GROUP BY attr.contract_no
          ) sto
ON mc.id = sto.contract_no;


-- 插入数据
INSERT OVERWRITE TABLE sahm_dws.dws_sas_ast_client_margin_contract_fee_di PARTITION (ds)
SELECT a.margin_contract_id
     , a.account_owner_id
     , a.client_id
     , a.member_id
     , a.fund_account
     , a.margin_type
     , a.margin_status
     , a.money_type
     , a.margin_trade_limit
     , a.exempt_commission_flag
     , a.pay_type
     , a.fee_amount
     , a.vat_fee_amount
     , a.stock_margin_amount
     , a.cash_margin_amount
     , a.margin_start_date
     , a.margin_end_date
     , a.margin_rescind_date
     , a.next_deduct_fee_date
     , a.fee_paid
     , a.vat_fee_paid
     , a.total_accrual_amount
     , COALESCE(a.margin_contract_feelog_id, b.margin_contract_feelog_id) AS margin_contract_feelog_id
     , COALESCE(a.used_days, b.used_days)                                 AS used_days
     , COALESCE(a.charging_days, b.charging_days)                         AS charging_days
     , COALESCE(a.charge_time, b.charge_time)                             AS charge_time
     , COALESCE(a.charge_status, b.charge_status)                         AS charge_status
     , COALESCE(a.deduct_fee_date, b.deduct_fee_date)                     AS deduct_fee_date
     , 'system'                                                           AS created_by
     , 'system'                                                           AS updated_by
     , CURRENT_TIMESTAMP()                                                AS created_time
     , CURRENT_TIMESTAMP()                                                AS updated_time
     , a.natural_start_time
     , a.natural_end_time
     , a.trade_start_date
     , a.trade_end_date
     , a.close_reason_desc
     , a.mura_management_fee
     , a.mura_management_fee_vat
     , a.mura_profit_interest_fee
     , a.mura_profit_interest_fee_vat
     , a.mura_type
     , a.mura_original_stock_code
     , a.mura_max_allow_price
     , a.facade_margin_flag
     , a.close_reason_code
     , a.special_margin_account_flag
     , a.order_info
     , '${execution_date}'
FROM margin_contract_detail a
LEFT JOIN sahm_dws.dws_sas_ast_client_margin_contract_fee_di b
ON a.margin_contract_id = b.margin_contract_id AND a.margin_contract_feelog_id = b.margin_contract_feelog_id AND
   b.ds = DATE_FORMAT(DATE_SUB('${execution_date}', 1), 'yyyy-MM-dd');

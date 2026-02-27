create view view_dwd_bss_oms_success_entrust
as
select
  trade.id as id
  ,trade.trade_date
  ,trade.account_owner_id
  ,trade.asset_account_id
  ,trade.entrust_id
  ,trade.amount
  ,trade.quantity
  ,trade.status
  ,trade.market
  ,trade.create_time_utc
  ,trade.transact_time
  ,trade.stock_code
  ,trade.stock_name
  ,trade.entrust_side
  ,trade.trade_platform
  ,trade.stock_type
  ,trade.order_id
  ,case when trade.money_type = 32 then 'SAR' else 'USD' end as money_type
  ,trade.commission
  ,member.id as member_id
  ,member.hs_no as hs_no
  ,case when stock_info.CODE is not null then 1 else 0 end as otc_flag
from (
    select
        a.id as id
         ,a.trade_date
         ,a.ACCOUNT_OWNER_ID as account_owner_id
         ,a.asset_account_id
         ,a.entrust_id
         ,a.AMOUNT   as amount
         ,a.quantity
         ,a.status
         ,a.market
         ,a.create_time_utc
         ,a.transact_time
         ,a.STOCK_CODE as stock_code
         ,a.stock_name
         ,a.ENTRUST_SIDE   as entrust_side
         ,a.trade_platform
         ,a.stock_type
         ,a.order_id
         ,a.money_type as money_type
         ,(coalesce(CAST((get_json_object(get_json_object(b.`order_fee`, '$.order'), '$.commission')) AS DECIMAL64(10,0)), 0)) + (coalesce(CAST((get_json_object(get_json_object(b.`order_fee`, '$.trade'), '$.commission')) AS DECIMAL64(10,0)), 0)) as commission
    from
        sahm_ods.ods_bss_oms_stock_success_entrust a
    left join
        sahm_ods.ods_bss_oms_stock_trade_order b
    on
         a.order_id = b.id
    union all
    select
        a.id
         ,a.trade_date
         ,a.ACCOUNT_OWNER_ID as account_owner_id
         ,a.asset_account_id
         ,a.entrust_id
         ,a.AMOUNT   as amount
         ,a.quantity
         ,a.status
         ,4 as market
         ,a.create_time_utc
         ,a.transact_time
         ,a.SYMBOL   as stock_code
         ,a.SECURITY_NAME  as stock_name
         ,a.ENTRUST_SIDE   as entrust_side
         ,a.trade_platform
         ,a.SECURITY_TYPE  as stock_type
         ,a.order_id
         ,a.CURRENCY  as money_type
         ,(coalesce(CAST((get_json_object(get_json_object(b.`order_fee`, '$.order'), '$.commission')) AS DECIMAL64(10,0)), 0)) + (coalesce(CAST((get_json_object(get_json_object(b.`order_fee`, '$.trade'), '$.commission')) AS DECIMAL64(10,0)), 0)) as commission
    from
        sahm_ods.ods_bss_oms_us_trade_success_entrust a
    left join
        sahm_ods.ods_bss_oms_us_trade_order b
    on
         a.order_id = b.id
) trade
left join (
  select
      member_id
       ,bss_account
       ,fund_account
  from
      sahm_ods.ods_hs_cif_customer_fund_account
  where
      status = 1
) fund_account
on
    trade.account_owner_id = fund_account.bss_account
    and substr(trade.asset_account_id, 2) = fund_account.fund_account
left join(
  select
    id
    ,hs_no
  from
    sahm_ods.ods_hs_member_member
  where
    status = 1
) member
on
  fund_account.member_id = member.id
left join(
  select
    `CODE`
    ,PLATE
  from
    sahm_ods.ods_bss_isdbiz_security_basic_info
  where
    PLATE = 32
) stock_info
on
  trade.stock_code = stock_info.CODE
where
  trade.status != -99

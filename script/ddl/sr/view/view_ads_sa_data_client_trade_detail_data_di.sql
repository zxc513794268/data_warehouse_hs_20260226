CREATE VIEW sahm_ads.view_ads_sa_data_client_trade_detail_data_di (init_date, member_id, sahm_no, client_id, fund_account, money_type, exchange_type, trade_date, entrust_way, entrust_way_varieties, entrust_bs, stock_code, security_code, stock_name, stock_name_en, stock_name_short, stock_type, stock_type_varieties, stock_plate, deri_stock_code, contract_size, trade_balance, trade_amount, trade_cnt, session_type, fare0, fare1, fare2, fare3, fare4, fare5, fare6, fare7, fare8, fare9, fare10, farex, created_by, updated_by, created_time, updated_time, attribution_channel, attribution_channel_name, channel_district, channel_department, parent_id1, parent_id1_name, parent_id2, parent_id2_name, product_type) COMMENT "VIEW" AS
SELECT  t.init_date
       ,t.member_id
       ,t.sahm_no
       ,t.client_id
       ,t.fund_account
       ,t.money_type
       ,t.exchange_type
       ,t.trade_date
       ,t.entrust_way
       ,coalesce(t2.enume_field_value_en,'Other')  AS entrust_way_varieties
       ,t.entrust_bs
       ,t.stock_code
       ,t.security_code
       ,t.stock_name
       ,t.stock_name_en
       ,t.stock_name_short
       ,t.stock_type
       ,CASE WHEN ((t.stock_type = 'OPTION') AND (t.exchange_type = 'P')) THEN 'US Option'
             WHEN (t.stock_type = 'STOCK') THEN 'Stocks'  ELSE 'Other Varieties' END AS stock_type_varieties
       ,t.stock_plate
       ,t.deri_stock_code
       ,t.contract_size
       ,t.trade_balance
       ,t.trade_amount
       ,t.trade_cnt
       ,t.session_type
       ,t.fare0
       ,t.fare1
       ,t.fare2
       ,t.fare3
       ,t.fare4
       ,t.fare5
       ,t.fare6
       ,t.fare7
       ,t.fare8
       ,t.fare9
       ,t.fare10
       ,t.farex
       ,t.created_by
       ,t.updated_by
       ,t.created_time
       ,t.updated_time
       ,t1.attribution_channel
       ,t1.attribution_channel_name
       ,t1.channel_district
       ,t1.channel_department
       ,t1.parent_id1
       ,t1.parent_id1_name
       ,t1.parent_id2
       ,t1.parent_id2_name
       ,t.product_type
FROM sahm_ads.ads_sa_data_client_trade_detail_data_di AS t
INNER JOIN sahm_ads.view_ads_sa_data_client_attribution_channel_channel_df AS t1
ON t.member_id = t1.member_id
left join
(
    SELECT distinct
        enume_field_value
        ,enume_field_value_en
    FROM sahm_dim.dim_sa_pub_data_dictionary_df
    where module_source='BSS'
    and enume_field='EntrustWayConstant'
    and table_field='entrust_way'
) t2
on t.entrust_way=t2.enume_field_value
WHERE t.status IN (1, 5);
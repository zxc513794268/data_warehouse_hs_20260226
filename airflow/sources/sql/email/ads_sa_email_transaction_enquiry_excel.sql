select
     IF(is_va_etf=1,'VA ETF',stock_type)           AS     `STOCK`
     ,market as `exchange Type`
     ,trade_date as `Trade Date`
     ,sett_date as `sett Date`
     ,ref_no                               as     `Ref.No.`
     ,client_code as `Client Code`
     ,coalesce(IF(market='P','NA',product),'N') as `Product(SAR)`
     ,english_name as `Client Name`
     ,settle_category as `Settlement Type`
     ,b_s as `B/S`
     ,shortsell                            as     `Short Sell`
     ,round(total_quantity,0) as `Quantity`
     ,round(average_price,2) as `Trade Price`
     ,stock_code as `Stock Code`
     ,stock_name as `Description`
     ,money_type                           as     `ccy`
     ,round(amount,2)                      as     `Amount`
     ,round(abs(settle_amount-amount),2)   as     `Total Cost`
     ,round(settle_amount,2)               as     `Net Amount`
     ,adviser_account                      as     `A.E.`
     ,round(ibond_interest,2)              as     `Accured Interest`
     ,round(fare1,2)                   as     `CMA fEE`
     ,round(fare0,2)                   as     `Commission`
     ,round(fare2,2)                   as     `Exchange Fee`
     ,round(fare3,2)                   as     `Settlement Fee`
     ,round(fare4,2)                   as     `Safekeeping Fee`
     ,round(fare5,2)                   as     `Clearing Fee`
     ,if(market='SA',round((farex-round(0.15*fare2,2)-round(0.15*fare3,2)-round(0.15*fare4,2)-round(0.15*fare5,2)),2),0) as `VAT Comm`
     ,if(market='SA',round(0.15*fare2,2),0) as `VAT Exchange fee`
     ,if(market='SA',round(0.15*fare3,2),0) as `VAT Sett fee`
     ,if(market='SA',round(0.15*fare4,2),0) as `VAT Safekeeping fee`
     ,if(market='SA',round(0.15*fare5,2),0) as `VAT Clearing fee`
     ,if(market='SA',round(farex,2),0) as `VAT`
     ,nvl(rectified_type,"")            as rectifiedType
from  sahm_ads.ads_sa_bss_report_transaction_enquiry_di
where ds = '{{ ds }}'
  and split(client_code,'-')[0]='410168221'
  and split(split(client_code,'-')[1],'[(]')[0]='100705981'
and market = 'SA'
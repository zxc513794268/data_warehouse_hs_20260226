from pyspark.sql import SparkSession
import sys


# new1334


def strQ2B(ustring):
    """把字符串全角转半角"""
    if ustring is None:
        return None
    ss = []
    for s in ustring:
        rstring = ""
        for uchar in s:
            inside_code = ord(uchar)
            if inside_code == 12288:  # 全角空格直接转换
                inside_code = 32
            elif (inside_code >= 65281 and inside_code <= 65374):  # 全角字符（除空格）根据关系转化
                inside_code -= 65248
            rstring += chr(inside_code)
        ss.append(rstring)
    return ''.join(ss)


def strB2Q(ustring):
    """把字符串半角转全角"""
    if ustring is None:
        return None
    ss = []
    for s in ustring:
        rstring = ""
        for uchar in s:
            inside_code = ord(uchar)
            if inside_code == 32:  # 全角空格直接转换
                inside_code = 12288
            elif (inside_code >= 33 and inside_code <= 126):  # 全角字符（除空格）根据关系转化
                inside_code += 65248
            rstring += chr(inside_code)
        ss.append(rstring)
    return ''.join(ss)


def str2Null(source):
    "字符串null转为null"
    if source == 'null':
        return None
    return source


def main():
    last_date = str(sys.argv[1])
    target_table = 'sahm_dim.dim_sa_pub_stock_basic_inf_df'
    dwd_sas_var_security_basic_info_di = 'sahm_dwd.dwd_sas_var_security_basic_info_di'  # 股票基础信息-主表
    dwd_sas_var_us_option_info_di = 'sahm_dwd.dwd_sas_var_us_option_info_di'  # 美股期权基础信息-主表
    dwd_sas_var_option_security_definition_df = 'sahm_dwd.dwd_sas_var_option_security_definition_df'
    ods_ksa_hq_security_definition_df = 'sahm_ods.ods_ksa_hq_security_definition_df'  # 港股行情
    ods_ksa_us_hq_security_definition_df = 'sahm_ods.ods_ksa_us_hq_security_definition_df'  # 美股行情
    ods_ksa_hq_general_security_definition_df = 'sahm_ods.ods_ksa_hq_general_security_definition_df'  # 沙股行情
    dwd_sas_var_sahm_us_fo_cstm_shs_df = "sahm_dwd.dwd_sas_var_sahm_us_fo_cstm_shs_df"  # 获取美股股本数量
    dwd_sas_var_saudi_market_data_df = "sahm_dwd.dwd_sas_var_saudi_market_data_df"  # 获取沙股股本数量
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    dwd_sas_var_security_basic_info_specific_df = "sahm_dwd.dwd_sas_var_security_basic_info_specific_df"  # 判断是否虚拟ETF
    spark.udf.register("strQ2B", strQ2B)
    spark.udf.register("strB2Q", strB2Q)
    spark.udf.register("str2Null", str2Null)

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # bss 股票信息 主表
    spark.sql(f"""
   SELECT code                                     AS stock_code
     , CASE market
           WHEN 1 THEN 'K'
           WHEN 2 THEN 'P'
           WHEN 8 THEN 'SA'
                  ELSE 'other'
       END                                      AS exchange_type
     , name                                     AS stock_name
     , english_name
     , arabic_name
     , CASE type
           WHEN ROUND(POW(2, 0))  THEN 'STOCK'
           WHEN ROUND(POW(2, 1))  THEN 'BOND'
           WHEN ROUND(POW(2, 2))  THEN 'TRST'
           WHEN ROUND(POW(2, 3))  THEN 'WRNT'
           WHEN ROUND(POW(2, 4))  THEN 'BWRT'
           WHEN ROUND(POW(2, 5))  THEN 'STOCK'
           WHEN ROUND(POW(2, 6))  THEN 'BOND'
           WHEN ROUND(POW(2, 7))  THEN 'FUND'
           WHEN ROUND(POW(2, 8))  THEN 'WRNT'
           WHEN ROUND(POW(2, 9))  THEN 'ETF'
           WHEN ROUND(POW(2, 10)) THEN 'STOCK'
           WHEN ROUND(POW(2, 11)) THEN 'BOND'
           WHEN ROUND(POW(2, 12)) THEN 'TRST'
           WHEN ROUND(POW(2, 13)) THEN 'OPTION'
           WHEN ROUND(POW(2, 14)) THEN 'BASKET_WARRANTS'
           WHEN ROUND(POW(2, 16)) THEN 'BWRT'
           WHEN ROUND(POW(2, 17)) THEN 'INLINE_WRNT'
           WHEN ROUND(POW(2, 18)) THEN 'STOCK'
           WHEN ROUND(POW(2, 19)) THEN 'ETF'
           WHEN ROUND(POW(2, 20)) THEN 'CEF'
           WHEN ROUND(POW(2, 21)) THEN 'REIT'
           WHEN ROUND(POW(2, 22)) THEN 'MUTUAL_FUND'
           WHEN ROUND(POW(2, 23)) THEN 'BOND'
           WHEN ROUND(POW(2, 24)) THEN 'RIGHT'
           WHEN ROUND(POW(2, 25)) THEN 'INDEX'
           WHEN ROUND(POW(2, 26)) THEN 'INDUSTRY'
                                  ELSE 'other'
       END
                                                AS stock_type
     , plate
     , total_market_value
     , cast(market_date as string)                              AS listing_date    --上市日期
     , NULL                                     AS delisting_date  --退市日期
     , IF(suspend_date = 0, NULL, cast(suspend_date as string)) AS suspend_date    --停牌日期
     , suspend_days                                                -- 停牌天数
     , NULL                                     AS expiration_date --到期日期
     , NULL                                     AS due_days        --到期天数
     , status 

    ,money_type
    ,price_step
    ,total_share_capital
    ,par_value
    ,isin
    ,price_ceiling
    ,price_floor
    ,max_quantity
    ,min_quantity
    ,entrust_way
    ,buy_sell_flag
    ,fund_back_flag
    ,stock_back_flag
    ,flag_bit
    ,features
    ,short_name
    ,cn_spell
    ,cn_spell_abbr
    ,price_code
    ,min_price
    ,trade_quantity
    ,short_sell_flag
    ,tax_flag
    ,min_trade_amount
    ,max_trade_amount
    ,ccass_code
    ,delete_flag
    ,grey_market_flag
    ,grey_market_date
    ,asset_grade
    ,underlying_code
    ,register_place
    ,tax_rate
    ,cas_flag
    ,pos_flag
    ,security_currency
    ,margin_flag
    ,inter_placement_flag
    ,arabic_abbr_name
    ,trade_security_name
    ,shariah_flag
    ,other_flag
FROM {dwd_sas_var_security_basic_info_di}
    where ds ='{last_date}'
    and delete_flag = 0
    """).createOrReplaceTempView('tmp_bss_info')

    # bss 期权信息 主表
    spark.sql(f"""
    SELECT  
        option_symbol as stock_code,
        option_name as stock_name ,
        concat(SUBSTRING_INDEX(option_symbol,' ',1),substr(SUBSTRING_INDEX(option_symbol,' ',-1),1,7),cast(round((substr(SUBSTRING_INDEX(option_symbol,' ',-1),-8)/1000)*10000,0) as int)) as security_code,
        'P' as exchange_type,
        'OPTION' as stock_type,
        underlying_security as parent_code,
        contract_size,
        delivery_quantity,
        null as listing_date,
        null as delisting_date,
        cast(suspend_date as string) as suspend_date,
        null as suspend_days,
        cast(expiration_date as string) as expiration_date,
        due_days,
        status,
        product_type,
        expiration_type,
        last_trading_date,
        settlement_ticker,
        delivery_security_code as underlying_code
    from   {dwd_sas_var_us_option_info_di}
    where ds='{last_date}'  and delete_flag = 0
    """).createOrReplaceTempView('tmp_us_option_info')
    spark.sql(f"""
    select code, specific as is_va_etf
from {dwd_sas_var_security_basic_info_specific_df}
where deleted='0'
    """).createOrReplaceTempView('tmp_va_etf')
    # 行情 期权
    spark.sql(f"""
    SELECT  
      stock_code as security_code ,
      str2Null(strQ2B( NVL(security_name,CONCAT(SUBSTRING_INDEX(stock_code,' ',1),'_',SUBSTR(SUBSTRING_INDEX(stock_code,' ',-1),1,7),'_',CAST((SUBSTR(SUBSTRING_INDEX(stock_code,' ',-1),-8)/1000) AS decimal(10,2)))))) as security_name,
        'US_OPTION' as security_type,
        parent_code,
        lot_size,
        option_type,
        strike_price,
        date_format(expire_date,'yyyyMMdd') expire_date
    from   {dwd_sas_var_option_security_definition_df}
    where status =1 
    """).createOrReplaceTempView('tmp_us_option_security_def')

    # 行情 港股、美股、沙股

    spark.sql(f"""
            SELECT
            SUBSTRING_INDEX(security_code,'.',1) as security_code
            ,'K' as exchange_type
            ,case `type` 
            when 10000 then 'HK_STOCK'
            when 10001 then 'HK_INDEX'
            when 10002 then 'HK_ETF'
            when 10003 then 'HK_TURBINE'
            when 10004 then 'HK_BWRT'
            when 10005 then 'HK_BOND'
            when 10006 then 'HK_FUND'
            when 10007 then 'HK_CONCEPT'
            when 10009 then 'HK_FUTURES'
            when 10016 then 'HK_INLINE_WARRANT'
            end as security_type
            ,security_name_gb   as security_name
            ,security_name_gccs as security_name_tc 
            ,security_short_name as security_name_en
            ,'' as security_name_sa
            ,listing_date   
            ,if(delisting_date =  0 ,null,delisting_date) delisting_date
            ,null as expire_date
            ,lot_size
            ,0 as is_china_biotics
        from  {ods_ksa_hq_security_definition_df}
        where ds='{last_date}'  and valid_status = 1 
        union all
        select 
            security_code
            ,'P' as exchange_type
            ,case type  
                  when 20000 then 'US_STOCK'  --美股股票
                  when 20001 then 'US_INDEX'  --美股指数
                  when 20002 then 'US_ETF'  --美股ETF
                  when 20003 then 'US_OPTION'  --美股期权
                  when 20005 then 'US_COMBINATION_OPTION'  --美股期权组合
                  when 20006 then 'US_INDUSTRY'  --美股行业板块
                  when 20007 then 'US_CONCEPT'  --美股概念板块
                  when 20008 then 'TEST'  --测试用
                  when 20009 then 'US_OTC'  --美股OTC股票
            end as security_type
            ,str2Null(strQ2B(IF(type = 20003, NVL(cn_name,CONCAT(SUBSTRING_INDEX(security_code,' ',1),'_',SUBSTR(SUBSTRING_INDEX(security_code,' ',-1),1,7),'_',CAST((SUBSTR(SUBSTRING_INDEX(security_code,' ',-1),-8)/1000) AS decimal(10,2)))), cn_name))) as stock_name
            ,str2Null(strQ2B(IF(type = 20003, NVL(cn_name_td,CONCAT(SUBSTRING_INDEX(security_code,' ',1),'_',SUBSTR(SUBSTRING_INDEX(security_code,' ',-1),1,7),'_',CAST((SUBSTR(SUBSTRING_INDEX(security_code,' ',-1),-8)/1000) AS decimal(10,2)))), cn_name_td)))   as stock_name_tc
            ,str2Null(strQ2B(IF(type = 20003, NVL(en_name,CONCAT(SUBSTRING_INDEX(security_code,' ',1),'_',SUBSTR(SUBSTRING_INDEX(security_code,' ',-1),1,7),'_',CAST((SUBSTR(SUBSTRING_INDEX(security_code,' ',-1),-8)/1000) AS decimal(10,2)))), en_name)))    as stock_name_en
            ,"" as security_name_sa
            ,date_format(listing_date,'yyyyMMdd') listing_date
            ,null as delisting_date
            ,date_format(expire_date,'yyyyMMdd')
            ,1 as lot_size
            ,is_china_biotics
        from  {ods_ksa_us_hq_security_definition_df}
        where ds='{last_date}' and valid_status = 1 
        union all
        SELECT 
            SUBSTRING_INDEX(security_code,'.',1) as security_code
            ,'SA' as exchange_type
            ,case data_type  
            when  60000 then 'SAUDI_STOCK'
            when  60001 then 'SAUDI_INDEX'
            when  60002 then 'SAUDI_ETF'
            when  60003 then 'SAUDI_REIT'
            when  60004 then 'SAUDI_CEF'
            when  60005 then 'SAUDI_RIGHT'
            when  60006 then 'SAUDI_BOND'
            end as security_type
            ,name   as security_name
            ,name_td as security_name_tc 
            ,name_en as security_name_en
            ,name_local as security_name_sa
            ,date_format(listing_date,'yyyyMMdd') listing_date 
            ,date_format(delisting_date,'yyyyMMdd') delisting_date 
            ,date_format(expire_date,'yyyyMMdd') expire_date 
            ,lot_size
            ,0 as is_china_biotics
        from   {ods_ksa_hq_general_security_definition_df}
        where market_type in ('SAFI','SAEQ','SASM') and ds ='{last_date}' and valid_status = 1
        """).createOrReplaceTempView('tmp_hq')

    # 板块信息

    spark.sql(f'''
          SELECT a.stock_code                                                                                     AS stock_code
     , b.security_code                                                                                  AS security_code
     , a.stock_type                                                                                     AS stock_type
     , b.security_type                                                                                  AS security_type
     , a.exchange_type                                                                                  AS exchange_type
     , NVL(a.stock_name, b.security_name)                                                               AS stock_name
     , b.security_name_tc                                                                               AS stock_name_tc
     , NVL(a.english_name, b.security_name_en)                                                          AS stock_name_en
     , NVL(a.arabic_name, b.security_name_sa)                                                           AS stock_name_sa
     , a.total_market_value                                                                             AS total_market_value
     , FROM_UNIXTIME(UNIX_TIMESTAMP(NVL(a.listing_date, b.listing_date), 'yyyyMMdd'), 'yyyy-MM-dd')     AS listing_date
     , FROM_UNIXTIME(UNIX_TIMESTAMP(NVL(a.delisting_date, b.delisting_date), 'yyyyMMdd'), 'yyyy-MM-dd') AS delisting_date
     , FROM_UNIXTIME(UNIX_TIMESTAMP(a.suspend_date, 'yyyyMMdd'), 'yyyy-MM-dd')                          AS suspend_date
     , a.suspend_days                                                                                   AS suspend_days
     , FROM_UNIXTIME(UNIX_TIMESTAMP(NVL(a.expiration_date, b.expire_date), 'yyyyMMdd'), 'yyyy-MM-dd')   AS expire_date
     , a.due_days                                                                                       AS due_days
     , b.lot_size                                                                                       AS lot_size
     , ''                                                                                               AS option_type
     , ''                                                                                               AS strike_price
     , b.is_china_biotics                                                                               AS is_china_biotics
     , NULL                                                                                             AS linked_stock
     , NULL                                                                                             AS contract_size
     , NULL                                                                                             AS delivery_quantity
     , a.status                                                                                         AS status
     , a.plate                                                                                            AS stock_plate
     , NULL                                                                                             AS stock_plate_name
     , a.money_type                                                                                     AS money_type
     , a.price_step                                                                                     AS price_step
     , a.total_share_capital                                                                            AS total_share_capital
     , a.par_value                                                                                      AS par_value
     , a.isin                                                                                           AS isin
     , a.price_ceiling                                                                                  AS price_ceiling
     , a.price_floor                                                                                    AS price_floor
     , a.max_quantity                                                                                   AS max_quantity
     , a.min_quantity                                                                                   AS min_quantity
     , a.entrust_way                                                                                    AS entrust_way
     , a.buy_sell_flag                                                                                  AS buy_sell_flag
     , a.fund_back_flag                                                                                 AS fund_back_flag
     , a.stock_back_flag                                                                                AS stock_back_flag
     , a.flag_bit                                                                                       AS flag_bit
     , a.features                                                                                       AS features
     , a.short_name                                                                                     AS short_name
     , a.cn_spell                                                                                       AS cn_spell
     , a.cn_spell_abbr                                                                                  AS cn_spell_abbr
     , a.price_code                                                                                     AS price_code
     , a.min_price                                                                                      AS min_price
     , a.trade_quantity                                                                                 AS trade_quantity
     , a.short_sell_flag                                                                                AS short_sell_flag
     , a.tax_flag                                                                                       AS tax_flag
     , a.min_trade_amount                                                                               AS min_trade_amount
     , a.max_trade_amount                                                                               AS max_trade_amount
     , a.ccass_code                                                                                     AS ccass_code
     , a.delete_flag                                                                                    AS delete_flag
     , a.grey_market_flag                                                                               AS grey_market_flag
     , a.grey_market_date                                                                               AS grey_market_date
     , a.asset_grade                                                                                    AS asset_grade
     , a.underlying_code                                                                                AS underlying_code
     , a.register_place                                                                                 AS register_place
     , a.tax_rate                                                                                       AS tax_rate
     , a.cas_flag                                                                                       AS cas_flag
     , a.pos_flag                                                                                       AS pos_flag
     , a.security_currency                                                                              AS security_currency
     , a.margin_flag                                                                                    AS margin_flag
     , a.inter_placement_flag                                                                           AS inter_placement_flag
     , a.arabic_abbr_name                                                                               AS arabic_abbr_name
     , a.trade_security_name                                                                            AS trade_security_name
     , a.shariah_flag                                                                                   AS shariah_flag
     , a.other_flag                                                                                     AS other_flag
     , COALESCE(smd.oss, fcs.free_shares_company_in, 0)                                                 AS stock_amount
     , NULL                                                                                             AS product_type
     , NULL                                                                                             AS expiration_type
     , NULL                                                                                             AS last_trading_date
     , NULL                                                                                             AS settlement_ticker
     , COALESCE(va.is_va_etf,0)                                                                         AS is_va_etf
     , CURRENT_TIMESTAMP                                                                                AS created_time
     , CURRENT_TIMESTAMP                                                                                AS updated_time
FROM tmp_bss_info a
     LEFT JOIN tmp_hq b
     ON a.stock_code = b.security_code
         AND a.exchange_type = b.exchange_type
--     沙股股本数量
     LEFT JOIN {dwd_sas_var_saudi_market_data_df} smd
     ON a.stock_code = smd.s
     AND a.exchange_type = 'SA'
     -- 美股股本数量
     LEFT JOIN {dwd_sas_var_sahm_us_fo_cstm_shs_df} fcs
     ON a.stock_code = fcs.symbol_nasdaq
      AND a.exchange_type = 'P'
      -- 虚拟ETF
      left join tmp_va_etf va
      on a.stock_code = va.code
UNION ALL
SELECT a.stock_code                                                                                   AS stock_code
     , a.security_code                                                                                AS security_code
     , a.stock_type                                                                                   AS stock_type
     , b.security_type                                                                                AS security_type
     , a.exchange_type                                                                                AS exchange_type
     , NVL(a.stock_name, b.security_name)                                                             AS stock_name
     , NVL(a.stock_name, b.security_name)                                                             AS stock_name_tc
     , NVL(a.stock_name, b.security_name)                                                             AS stock_name_en
     , NVL(a.stock_name, b.security_name)                                                             AS stock_name_sa
     , CAST('0.00' AS DECIMAL(32, 9))                                                                 AS total_market_value
     , FROM_UNIXTIME(UNIX_TIMESTAMP(a.listing_date, 'yyyyMMdd'), 'yyyy-MM-dd')                        AS listing_date
     , FROM_UNIXTIME(UNIX_TIMESTAMP(a.delisting_date, 'yyyyMMdd'), 'yyyy-MM-dd')                      AS delisting_date
     , FROM_UNIXTIME(UNIX_TIMESTAMP(a.suspend_date, 'yyyyMMdd'), 'yyyy-MM-dd')                        AS suspend_date
     , a.suspend_days                                                                                 AS suspend_days
     , FROM_UNIXTIME(UNIX_TIMESTAMP(NVL(a.expiration_date, b.expire_date), 'yyyyMMdd'), 'yyyy-MM-dd') AS expire_date
     , a.due_days                                                                                     AS due_days
     , b.lot_size                                                                                     AS lot_size
     , b.option_type                                                                                  AS option_type
     , b.strike_price                                                                                 AS strike_price
     , 0                                                                                              AS is_china_biotics
     , NVL(a.parent_code, b.parent_code)                                                              AS linked_stock
     , a.contract_size                                                                                AS contract_size
     , a.delivery_quantity                                                                            AS delivery_quantity
     , a.status                                                                                       AS status
     , NULL                                                                                           AS stock_plate
     , NULL                                                                                           AS stock_plate_name
     , NULL                                                                                           AS money_type
     , NULL                                                                                           AS price_step
     , NULL                                                                                           AS total_share_capital
     , NULL                                                                                           AS par_value
     , NULL                                                                                           AS isin
     , NULL                                                                                           AS price_ceiling
     , NULL                                                                                           AS price_floor
     , NULL                                                                                           AS max_quantity
     , NULL                                                                                           AS min_quantity
     , NULL                                                                                           AS entrust_way
     , NULL                                                                                           AS buy_sell_flag
     , NULL                                                                                           AS fund_back_flag
     , NULL                                                                                           AS stock_back_flag
     , NULL                                                                                           AS flag_bit
     , NULL                                                                                           AS features
     , NULL                                                                                           AS short_name
     , NULL                                                                                           AS cn_spell
     , NULL                                                                                           AS cn_spell_abbr
     , NULL                                                                                           AS price_code
     , NULL                                                                                           AS min_price
     , NULL                                                                                           AS trade_quantity
     , NULL                                                                                           AS short_sell_flag
     , NULL                                                                                           AS tax_flag
     , NULL                                                                                           AS min_trade_amount
     , NULL                                                                                           AS max_trade_amount
     , NULL                                                                                           AS ccass_code
     , NULL                                                                                           AS delete_flag
     , NULL                                                                                           AS grey_market_flag
     , NULL                                                                                           AS grey_market_date
     , NULL                                                                                           AS asset_grade
     , underlying_code                                                                                AS underlying_code
     , NULL                                                                                           AS register_place
     , NULL                                                                                           AS tax_rate
     , NULL                                                                                           AS cas_flag
     , NULL                                                                                           AS pos_flag
     , NULL                                                                                           AS security_currency
     , NULL                                                                                           AS margin_flag
     , NULL                                                                                           AS inter_placement_flag
     , NULL                                                                                           AS arabic_abbr_name
     , NULL                                                                                           AS trade_security_name
     , NULL                                                                                           AS shariah_flag
     , NULL                                                                                           AS other_flag
     ,0                                                                                                 AS stock_amount
     , product_type                                                                                   AS product_type
     , expiration_type                                                                                AS expiration_type
     , last_trading_date                                                                              AS last_trading_date
     , settlement_ticker                                                                              AS settlement_ticker
     , 0                                                                                              AS is_va_etf  
     , CURRENT_TIMESTAMP                                                                              AS created_time
     , CURRENT_TIMESTAMP                                                                              AS updated_time
FROM tmp_us_option_info a
     LEFT JOIN tmp_us_option_security_def b ON a.security_code = b.security_code
        ''').createOrReplaceTempView('tmp_result')
    spark.sql(f"insert overwrite table {target_table} partition(ds = '{last_date}') select * from tmp_result")


if __name__ == '__main__':
    main()

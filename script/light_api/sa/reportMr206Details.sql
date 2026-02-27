/*
@author:   junpeng.quan
@time:     2025/5/12 14:28
@version:  1.0.0
@desc:     沙特206号报表-明细数据
@modify:   
*/


SELECT sahm_id
     , account_owner_id     AS client_id
     , client_name
     , murabaha_asset_account
     , inverstor_id
     , csd_account
     , murabaha_contract_no AS murabaha_contract_id
     , margin_start_date    AS contract_start_date
     , margin_end_date      AS contract_end_date
     , interest
     , currency
     , facility_limit_amount
     , profit_interest_fee
     , account_opening_date
     , transaction_reference
     , d_w                  AS `DW`
     , transaction_type
     , transaction_date
     , total_amount_paid
     , narrative
     , input_person
     , bank_name
     , bank_account
FROM ads_sa_bss_report_mutual_fund_investing_di
<where>
    <choose>
        <when test="businessDate != null">
            #{businessDate} between margin_start_date and coalesce(margin_end_date, 99999999)
        </when>
        <when test="contractStartDate != null and contractEndDate != null">
            margin_start_date between #{contractStartDate} and #{contractEndDate}
        </when>
        <when test="rescindStartDate != null and rescindEndDate != null">
            margin_end_date between #{rescindStartDate} and #{rescindEndDate}
        </when>
    </choose>
    <if test="accountOwnerId != null">
        and account_owner_id = #{accountOwnerId}
    </if>
</where>
order by account_owner_id, murabaha_contract_no, order_col
<if test="pageNo != null and pageSize != null">
       <bind name="offset" value="((pageNo - 1) * pageSize)"/>
        limit ${pageSize} offset ${offset}
</if>;
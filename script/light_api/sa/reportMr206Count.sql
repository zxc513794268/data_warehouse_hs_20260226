/*
@author:   junpeng.quan
@time:     2025/5/12 14:28
@version:  1.0.0
@desc:     沙特206号报表-总记录数
@modify:   
*/


SELECT COUNT(1) AS total_count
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
</where>;
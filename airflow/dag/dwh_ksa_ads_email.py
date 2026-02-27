from datetime import datetime, timedelta, time

from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.email_operator import EmailOperator
from DataToExcel import DataToExcelTransfer
from jobCheckMark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.python_operator import ShortCircuitOperator
from utils.schedule import check_trade_status, check_first_settle_status, check_schedule_day
from utils.developer import Developer
from utils.phone_bot import call_up
from airflow.sensors.time_sensor import TimeSensor
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")
curr_env = Variable.get("curr_env")  # 当前环境
email_config = Variable.get("email_config", deserialize_json=True)

default_args = {
    'start_date': datetime(2020, 11, 3),
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'depends_on_past': False,
    'ding_on_failure': True,
    'sla': timedelta(minutes=20),
    'on_success_callback': success_callback,
    'on_failure_callback': call_up,
    'params': {"phone_num": Developer.Junpeng.value}

}

dag = DAG(
    dag_id="DWH-KSA-ADS-EMAIL",
    default_args=default_args,
    schedule_interval="40 00 * * *",
    concurrency=8,
    template_searchpath=[Variable.get('sql_script')]
)

start = BashOperator(
    task_id="start",
    bash_command="mkdir -p {{ var.value.email_data }}",
    dag=dag
)

daily = DummyOperator(
    task_id="daily",
    dag=dag
)

check_us_trade_status = ShortCircuitOperator(
    dag=dag,
    task_id='check_us_trade_status',
    python_callable=check_trade_status,
    op_kwargs={
        'date': '{{ ds }}',
        'col_name': 'us_trade_status'
    }
)

check_sa_trade_status = ShortCircuitOperator(
    dag=dag,
    task_id='check_sa_trade_status',
    python_callable=check_trade_status,
    op_kwargs={
        'date': '{{ next_ds }}',
        'col_name': 'sa_trade_status'
    }
)

check_pre_biz_status = ShortCircuitOperator(
    dag=dag,
    task_id='check_pre_biz_status',
    python_callable=check_trade_status,
    op_kwargs={
        'date': '{{ ds }}',
        'col_name': '(sa_trade_status + us_trade_status)'
    }
)

time_sensor_0430 = TimeSensor(
    task_id='time_sensor_0430',
    target_time=time(hour=4, minute=30),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

time_sensor_0500 = TimeSensor(
    task_id='time_sensor_0500',
    target_time=time(hour=5),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

time_sensor_1100 = TimeSensor(
    task_id='time_sensor_1100',
    target_time=time(hour=11),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

time_sensor_1600 = TimeSensor(
    task_id='time_sensor_1600',
    target_time=time(hour=16, minute=00),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

time_sensor_1800 = TimeSensor(
    task_id='time_sensor_1800',
    target_time=time(hour=18, minute=00),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

first_settle_status_week = ShortCircuitOperator(
    dag=dag,
    task_id='first_settle_status_week',
    python_callable=check_first_settle_status,
    op_kwargs={
        'date': '{{ ds }}',
        'condition': "trade_date between date_sub(next_day('{{ ds }}', 'Mo'), 7) and date_sub(next_day('{{ ds }}', 'Mo'), 1)"
    }
)

monday = ShortCircuitOperator(
    dag=dag,
    task_id='monday',
    python_callable=check_schedule_day,
    op_kwargs={
        'date': '{{ next_ds }}',
        'period': 'week',
        'days': [1]
    }
)

mon_1_or_15 = ShortCircuitOperator(
    dag=dag,
    task_id='mon_1_or_15',
    python_callable=check_schedule_day,
    op_kwargs={
        'date': '{{ ds }}',
        'period': 'month',
        'days': [1, 15]
    }
)

thursday = ShortCircuitOperator(
    dag=dag,
    task_id='thursday',
    python_callable=check_schedule_day,
    op_kwargs={
        'date': '{{ next_ds }}',
        'period': 'week',
        'days': [4]
    }
)

start >> [daily, time_sensor_0430, time_sensor_0500, time_sensor_1600, first_settle_status_week, monday, time_sensor_1100, thursday,
          mon_1_or_15]

table_check_dim_sa_pub_trade_date_df = TableCheckOperator(
    task_id="table_check_dim_sa_pub_trade_date_df",
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_trade_date_df"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

start >> table_check_dim_sa_pub_trade_date_df >> [check_us_trade_status, check_sa_trade_status, check_pre_biz_status]

# ======================================================================================================================

table_check_ads_sa_email_client_income_1d_data_di = TableCheckOperator(
    task_id="table_check_ads_sa_email_client_income_1d_data_di",
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_ast_client_penalty_inf_di",
           "dws_sas_trd_client_fund_jour_di", "dim_sa_pub_trade_date_df"
           ],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_client_income_1d_data_di = BashOperator(
    task_id="ads_sa_email_client_income_1d_data_di",
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    bash_command=f" sh {ads_script_dir}/ads_sa_email_client_income_1d_data_di.sh" + " {{ ds }} " + curr_env
)

daily >> table_check_ads_sa_email_client_income_1d_data_di >> ads_sa_email_client_income_1d_data_di

# ======================================================================================================================
# sahm经营日报表

table_check_ads_sa_email_business_situation_data_di = TableCheckOperator(
    task_id="table_check_ads_sa_email_business_situation_data_di",
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_asset_jour_inf_di", "dws_sas_ast_client_asset_inf_di", "dws_sas_pub_user_first_data_df"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_business_situation_data_di = BashOperator(
    task_id="ads_sa_email_business_situation_data_di",
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    bash_command=f" sh {ads_script_dir}/ads_sa_email_business_situation_data_di.sh" + " {{ ds }} " + curr_env
)

ads_sa_email_business_situation_data_di_excel = DataToExcelTransfer(
    task_id="ads_sa_email_business_situation_data_di_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_business_situation_data_di_excel.sql",
    sheet_name="日数据",
    filepath="{{ var.value.email_data }}" + "/sahm_business_situation_data.xls",
    dag=dag
)

ads_sa_email_business_situation_data_mi = BashOperator(
    task_id="ads_sa_email_business_situation_data_mi",
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    bash_command=f" sh {ads_script_dir}/ads_sa_email_business_situation_data_mi.sh" + " {{ ds }} " + curr_env
)

ads_sa_email_business_situation_data_mi_excel = DataToExcelTransfer(
    task_id="ads_sa_email_business_situation_data_mi_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_business_situation_data_mi_excel.sql",
    sheet_name="月数据",
    filepath="{{ var.value.email_data }}" + "/sahm_business_situation_data.xls",
    dag=dag
)

send_sa_email_business_situation_data_di = EmailOperator(
    task_id="send_sa_email_business_situation_data_di",
    to=email_config.get("send_sa_email_business_situation_data_di"),
    # to=["ge.xu@hstong.com", "jess@vcglg.com", "wellpha.wu@hstong.com", "sherlyn.zhang@hstong.com"],
    subject="Sahm经营日报表-{{ ds_nodash }}",
    html_content=f"""
    各位好，附件是 沙特经营日报数据，请查收，如有问题，请及时与数据中心联系，谢谢。<br>
    说明：<br>
    1. 交易相关数据按照交易日统计 <br>
    2. 入/出资包含入/出金+转入/出股的数据<br>
    3. 流失客户的定义：入资客户中，有出金动作，且出金到100SAR以下为流失客户<br>
    4. 当日/月代割代缴收款：总收款剔除收入项(佣金+结算费+平台费)的其它费用<br>
    5. 总收入=交易佣金 + 结算费 + 平台费 + 美元融资总收入 + 沙元合约总收入<br>
    6. 金额汇率：1USD = 3.75SAR<br>
    7. 金额字段统一换算成USD<br>
    8. 沙股有包含成交纠正场景，因此每天数据会同步更新上一个沙股交易日的数据<br>
    9. 人均收入贡献 = (总佣金+美元融资总收入+沙元合约总收入)/总入资人数<br>
    10. 截至当前总收入(usd)：包含佣金+结算手续费+平台费+融资收入<br>
    11. 截至当前总收款(包含所有代收项)：包含佣金+结算手续费+平台费+融资收入+代收入项<br>
    Modified Log:<br>
	20240813: 1. 流失用户定义由出资至100SAR以下调整为出资至小于10SAR以下<br>
			  2. 有效客户定义由当前资产大于100SAR调整为当前资产大于10SAR<br>
			  3. 收入、代收费用、总收款拆分当日/月、截至当日/月<br>
			  4. 总收入新增平台费<br>
    """,
    # cc=["david.jw.qiao@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com"],
    files=["{{ var.value.email_data }}/sahm_business_situation_data_{{ ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

daily >> table_check_ads_sa_email_business_situation_data_di >> [ads_sa_email_business_situation_data_di,
                                                                 ads_sa_email_business_situation_data_mi] >> ads_sa_email_business_situation_data_di_excel >> ads_sa_email_business_situation_data_mi_excel >> send_sa_email_business_situation_data_di

ads_sa_email_client_income_1d_data_di >> ads_sa_email_business_situation_data_di_excel

# ======================================================================================================================
# 交易日报表 - 沙股交易日报表

ads_sa_email_sa_trade_day_data_df_excel = DataToExcelTransfer(
    task_id="ads_sa_email_sa_trade_day_data_df_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ next_ds_nodash }}",
    sql="email/ads_sa_email_sa_trade_day_data_df_excel.sql",
    sheet_name="日数据",
    filepath="{{ var.value.email_data }}" + "/sahm_sa_trade_day_data.xls",
    dag=dag
)

ads_sa_email_sa_trade_month_data_df_excel = DataToExcelTransfer(
    task_id="ads_sa_email_sa_trade_month_data_df_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ next_ds_nodash }}",
    sql="email/ads_sa_email_sa_trade_month_data_df_excel.sql",
    sheet_name="月数据",
    filepath="{{ var.value.email_data }}" + "/sahm_sa_trade_day_data.xls",
    dag=dag
)

send_sa_email_sa_trade_day_data_df = EmailOperator(
    task_id="send_sa_email_sa_trade_day_data_df",
    # to=["junpeng.quan@hstong.com", "murong.xie@hstong.com"],
    to=["ge.xu@hstong.com", "jess@vcglg.com", "wellpha.wu@hstong.com", "sherlyn.zhang@hstong.com"],
    subject="Sahm沙股交易日报表-{{ next_ds_nodash }}",
    html_content=f"""
    各位好，附件是 沙特沙股交易日数据，请查收，如有问题，请及时与数据中心联系，谢谢。<br>
    说明：<br>
    1. 数据来源于未清算的交易数据，可能与清算后的数据存在差异,仅供参考<br>
    2. 金额对应各市场的原币种<br>
    """,
    # cc=["david.jw.qiao@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com"],
    files=["{{ var.value.email_data }}/sahm_sa_trade_day_data_{{ next_ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

[check_sa_trade_status,
 time_sensor_1600] >> ads_sa_email_sa_trade_day_data_df_excel >> ads_sa_email_sa_trade_month_data_df_excel >> send_sa_email_sa_trade_day_data_df

# ======================================================================================================================
# 交易日报表 - 美股交易日报表

ads_sa_email_us_trade_day_data_df_excel = DataToExcelTransfer(
    task_id="ads_sa_email_us_trade_day_data_df_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_us_trade_day_data_df_excel.sql",
    sheet_name="日数据",
    filepath="{{ var.value.email_data }}" + "/sahm_us_trade_day_data.xls",
    dag=dag
)

ads_sa_email_us_trade_month_data_df_excel = DataToExcelTransfer(
    task_id="ads_sa_email_us_trade_month_data_df_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_us_trade_month_data_df_excel.sql",
    sheet_name="月数据",
    filepath="{{ var.value.email_data }}" + "/sahm_us_trade_day_data.xls",
    dag=dag
)

send_sa_email_us_trade_day_data_df = EmailOperator(
    task_id="send_sa_email_us_trade_day_data_df",
    # to=["junpeng.quan@hstong.com", "murong.xie@hstong.com"],
    to=["ge.xu@hstong.com", "jess@vcglg.com", "wellpha.wu@hstong.com", "sherlyn.zhang@hstong.com"],
    subject="Sahm美股交易日报表-{{ ds_nodash }}",
    html_content=f"""
    各位好，附件是 沙特美股交易数据，请查收，如有问题，请及时与数据中心联系，谢谢。<br>
    说明：<br>
    1. 数据来源于未清算的盘后数据，可能与清算后的数据存在差异,仅供参考<br>
    2. 股票交易数据是剔除期权的相关数据<br>
    3. 期权和股票的交易笔数剔除了期权行权、指派、到期清理的记录<br>
    4. 金额对应各市场的原币种<br>
    """,
    # cc=["david.jw.qiao@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com"],
    files=["{{ var.value.email_data }}/sahm_us_trade_day_data_{{ ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

[check_us_trade_status,
 time_sensor_0430] >> ads_sa_email_us_trade_day_data_df_excel >> ads_sa_email_us_trade_month_data_df_excel >> send_sa_email_us_trade_day_data_df

# =======================================================================================================================

# 18号报表-用户持仓邮件

table_check_ads_sa_email_stock_holding_report = TableCheckOperator(
    task_id="table_check_ads_sa_email_stock_holding_report",
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_sa_report_branch_holding_detail_pat_di"],
    dag=dag,
    retries=30,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_stock_holding_report_excel = DataToExcelTransfer(
    task_id="ads_sa_email_stock_holding_report_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_stock_holding_report_excel.sql",
    sheet_name="data",
    filepath="{{ var.value.email_data }}" + "/stock_holding_report.xls",
    dag=dag
)
ads_sa_email_stock_holding_report_zip = BashOperator(
    task_id='ads_sa_email_stock_holding_report_zip',
    bash_command='cd {{ var.value.email_data }} && zip stock_holding_report_{{ ds_nodash }}.zip stock_holding_report_{{ ds_nodash }}.xls && rm stock_holding_report_{{ ds_nodash }}.xls',
    dag=dag
)
send_ads_sa_email_stock_holding_report = EmailOperator(
    task_id="send_ads_sa_email_stock_holding_report",
    to=["keith.lee@valuable.com.hk"],
    # to=["junpeng.quan@hstong.com"],
    subject="Stock Holding Report-{{ ds_nodash }}",
    html_content=f"""
    大家好，附件是 Stock Holding Report 美股持仓数据，请查收，如有问题，请及时联系，谢谢～～
    """,
    cc=["david.jw.qiao@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com", "louzhu.ouyang@hstong.com",
        "byron.wu@hstong.com"],
    files=["{{ var.value.email_data }}/stock_holding_report_{{ ds_nodash }}.zip"],
    mime_charset='utf-8',
    dag=dag
)

check_pre_biz_status >> table_check_ads_sa_email_stock_holding_report >> ads_sa_email_stock_holding_report_excel >> ads_sa_email_stock_holding_report_zip >> send_ads_sa_email_stock_holding_report

# ======================================================================================================================

# Sahm每周交易数据报表

table_check_ads_sa_email_ops_trade_week_data_wi = TableCheckOperator(
    task_id="table_check_ads_sa_email_ops_trade_week_data_wi",
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_data_client_income_data_di", "ads_sa_data_client_income_data_member_di",
           "dws_sas_pub_user_first_data_df",
           "dws_sas_trd_client_trade_success_detail_di", "dws_sas_trd_client_asset_jour_inf_di",
           "dws_sas_ast_client_asset_inf_di"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_ops_trade_week_data_wi = BashOperator(
    task_id="ads_sa_email_ops_trade_week_data_wi",
    dag=dag,
    execution_timeout=timedelta(seconds=7200),
    bash_command=f" sh {ads_script_dir}/ads_sa_email_ops_trade_week_data_wi.sh" + " {{ ds }} " + curr_env
)

ads_sa_email_ops_trade_week_data_wi_excel = DataToExcelTransfer(
    task_id="ads_sa_email_ops_trade_week_data_wi_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_ops_trade_week_data_wi_excel.sql",
    sheet_name="周数据",
    filepath="{{ var.value.email_data }}" + "/ops_trade_week_data.xls",
    dag=dag
)

send_sa_email_ops_trade_week_data_wi = EmailOperator(
    task_id="send_sa_email_ops_trade_week_data_wi",
    # to=["junpeng.quan@hstong.com", "murong.xie@hstong.com"],
    to=["jingmin.chen@hstong.com", "xq.zeng@hstong.com", "doreen.deng@hstong.com", "elaine.yang@hstong.com",
        "qiqi.deng@hstong.com", "jason.li@hstong.com"],
    subject="Sahm每周交易数据报表-{{ ds_nodash }}",
    html_content=f"""
    各位好，附件是Sahm每周交易数据报表，请查收，如有问题，请及时与数据中心联系，谢谢。<br>
    """,
    cc=["david.jw.qiao@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com"],
    files=["{{ var.value.email_data }}/ops_trade_week_data_{{ ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

first_settle_status_week >> table_check_ads_sa_email_ops_trade_week_data_wi >> ads_sa_email_ops_trade_week_data_wi >> ads_sa_email_ops_trade_week_data_wi_excel >> send_sa_email_ops_trade_week_data_wi

# =======================================================================================================================
# Sahm周运营数据邮件
#
# table_check_ads_sa_email_op_mkt_invited_wi = TableCheckOperator(
#     task_id="table_check_ads_sa_email_op_mkt_invited_wi",
#     conn_id='airflow_db',
#     database_type='mysql',
#     table=["dwd_mkt_member_coupon_df", "dws_sas_pub_user_first_data_df", "dwd_sa_mkt_member_invitation_df",
#            "dws_sas_trd_client_asset_jour_inf_di", "dwd_mkt_stock_card_df",
#            "dws_sas_trd_client_trade_success_detail_di", "dws_sas_ast_client_asset_inf_di",
#            "dwd_sa_mkt_member_invite_task_log_di"],
#     dag=dag,
#     retries=20,
#     retry_delay=timedelta(minutes=5)
# )
#
# ads_sa_email_op_mkt_invited_wi = BashOperator(
#     task_id="ads_sa_email_op_mkt_invited_wi",
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     bash_command=f" sh {ads_script_dir}/ads_sa_email_op_mkt_invited_wi.sh" + " {{ ds }} " + curr_env
# )
#
# ads_sa_email_op_mkt_coupon_template_his_wi_excel = DataToExcelTransfer(
#     task_id="ads_sa_email_op_mkt_coupon_template_his_wi_excel",
#     conn_id="hive_server_ro",
#     conn_type="hive",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_op_mkt_coupon_template_his_wi_excel.sql",
#     sheet_name="卡卷",
#     filepath="{{ var.value.email_data }}" + "/op_mkt_invited_week_data.xls",
#     dag=dag
# )
#
# ads_sa_email_op_mkt_coupon_no_exchanged_user_his_wi_excel = DataToExcelTransfer(
#     task_id="ads_sa_email_op_mkt_coupon_no_exchanged_user_his_wi_excel",
#     conn_id="hive_server_ro",
#     conn_type="hive",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_op_mkt_coupon_no_exchanged_user_his_wi_excel.sql",
#     sheet_name="激活未兑换卡卷用户",
#     filepath="{{ var.value.email_data }}" + "/coupon_no_exchanged_data.xls",
#     dag=dag
# )
#
# ads_sa_email_op_mkt_inviter_penetration_his_wi_excel = DataToExcelTransfer(
#     task_id="ads_sa_email_op_mkt_inviter_penetration_his_wi_excel",
#     conn_id="hive_server_ro",
#     conn_type="hive",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_op_mkt_inviter_penetration_his_wi_excel.sql",
#     sheet_name="邀请渗透率",
#     filepath="{{ var.value.email_data }}" + "/op_mkt_invited_week_data.xls",
#     dag=dag
# )
#
# ads_sa_email_op_mkt_invited_wi_excel = DataToExcelTransfer(
#     task_id="ads_sa_email_op_mkt_invited_wi_excel",
#     conn_id="hive_server_ro",
#     conn_type="hive",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_op_mkt_invited_wi_excel.sql",
#     sheet_name="邀请周新增",
#     filepath="{{ var.value.email_data }}" + "/op_mkt_invited_week_data.xls",
#     dag=dag
# )
#
# ads_sa_email_op_mkt_invited_his_wi_excel = DataToExcelTransfer(
#     task_id="ads_sa_email_op_mkt_invited_his_wi_excel",
#     conn_id="hive_server_ro",
#     conn_type="hive",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_op_mkt_invited_his_wi_excel.sql",
#     sheet_name="邀请历史累计",
#     filepath="{{ var.value.email_data }}" + "/op_mkt_invited_week_data.xls",
#     dag=dag
# )
#
# ads_sa_email_op_mkt_wool_user_wi_excel = DataToExcelTransfer(
#     task_id="ads_sa_email_op_mkt_wool_user_wi_excel",
#     conn_id="hive_server_ro",
#     conn_type="hive",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_op_mkt_wool_user_wi_excel.sql",
#     sheet_name="羊毛用户总计",
#     filepath="{{ var.value.email_data }}" + "/op_mkt_invited_week_data.xls",
#     dag=dag
# )
#
# ads_sa_email_op_mkt_wool_user_detail_wi_excel = DataToExcelTransfer(
#     task_id="ads_sa_email_op_mkt_wool_user_detail_wi_excel",
#     conn_id="hive_server_ro",
#     conn_type="hive",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_op_mkt_wool_user_detail_wi_excel.sql",
#     sheet_name="羊毛用户明细",
#     filepath="{{ var.value.email_data }}" + "/op_mkt_invited_week_data.xls",
#     dag=dag
# )
#
# send_sa_email_op_mkt_invited_wi = EmailOperator(
#     task_id="send_sa_email_op_mkt_invited_wi",
#     # to=["junpeng.quan@hstong.com", "murong.xie@hstong.com"],
#     to=["winee.zhang@hstong.com", "lena.li@hstong.com", "qiqi.deng@hstong.com", "ether.li@hstong.com",
#         "jason.li@hstong.com", "serena.ren@hstong.com"],
#     subject="Sahm周运营营销报表-{{ ds_nodash }}",
#     html_content=f"""
#     各位好，附件是Sahm周运营营销报表，请查收，如有问题，请及时与数据中心联系，谢谢。<br>
#     """,
#     cc=["elaine.yang@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com"],
#     files=[
#         "{{ var.value.email_data }}/op_mkt_invited_week_data_{{ ds_nodash }}.xls",
#         "{{ var.value.email_data }}/coupon_no_exchanged_data_{{ ds_nodash }}.xls"
#     ],
#     mime_charset='utf-8',
#     dag=dag
# )
#
# monday >> table_check_ads_sa_email_op_mkt_invited_wi >> ads_sa_email_op_mkt_invited_wi >> ads_sa_email_op_mkt_coupon_template_his_wi_excel >> ads_sa_email_op_mkt_coupon_no_exchanged_user_his_wi_excel >> ads_sa_email_op_mkt_inviter_penetration_his_wi_excel >> ads_sa_email_op_mkt_invited_wi_excel >> ads_sa_email_op_mkt_invited_his_wi_excel >> ads_sa_email_op_mkt_wool_user_wi_excel >> ads_sa_email_op_mkt_wool_user_detail_wi_excel >> send_sa_email_op_mkt_invited_wi

# ======================================================================================================================
# 沙特-社区资讯覆盖度邮件

ads_sa_email_cms_news_coverage_data_excel = DataToExcelTransfer(
    task_id="ads_sa_email_cms_news_coverage_data_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ next_ds_nodash }}",
    sql="email/ads_sa_email_cms_news_coverage_data_excel.sql",
    sheet_name='data',
    filepath="{{ var.value.email_data }}" + "/cms_news_coverage_data.xlsx",
    trigger_rule='all_success',
    dag=dag
)

send_sa_email_cms_news_coverage_data = EmailOperator(
    task_id="send_sa_email_cms_news_coverage_data",
    to=['leonard.li@hstong.com', 'bruce.liang@hstong.com'],
    subject="Sahm资讯个股覆盖度数据-{{ next_ds_nodash }}",
    html_content="各位好，附件为Sahm资讯个股覆盖度数据，请查收，如有问题，请及时与数据中心联系，谢谢.",
    cc=["junpeng.quan@hstong.com", "murong.xie@hstong.com"],
    files=[
        "{{ var.value.email_data }}/cms_news_coverage_data_{{ next_ds_nodash }}.xlsx"
    ],
    mime_charset='utf-8',
    dag=dag
)

[thursday, time_sensor_1100] >> ads_sa_email_cms_news_coverage_data_excel >> send_sa_email_cms_news_coverage_data

# ======================================================================================================================
# 沙特-用户入资变更报表邮件
table_check_ads_sa_email_attribution_user_data = TableCheckOperator(
    task_id="table_check_ads_sa_email_attribution_user_data",
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_market_channel_df", "dws_sas_pty_user_info_df",
           "dwd_sas_chn_member_attribution_node_df", "dws_sas_pub_user_first_data_df"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_attribution_user_data_excel = DataToExcelTransfer(
    task_id="ads_sa_email_attribution_user_data_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_attribution_user_data_excel.sql",
    sheet_name="用户数据",
    filepath="{{ var.value.email_data }}" + "/ads_sa_email_attribution_user_data.csv",
    dag=dag
)
ads_sa_email_attribution_user_data_zip = BashOperator(
    task_id='ads_sa_email_attribution_user_data_zip',
    bash_command='cd {{ var.value.email_data }} && zip ads_sa_email_attribution_user_data_{{ ds_nodash }}.zip ads_sa_email_attribution_user_data_{{ ds_nodash }}.csv && rm ads_sa_email_attribution_user_data_{{ ds_nodash }}.csv',
    dag=dag
)
send_ads_sa_email_attribution_user_data = EmailOperator(
    task_id="send_ads_sa_email_attribution_user_data",
    to=['chantal.chen@hstong.com', 'leon.zheng@hstong.com'],
    # to=['byron.wu@hstong.com'],
    subject="Sahm用户入资变更邮件数据",
    html_content="各位好，附件为Sahm用户入资变更报表邮件数据，请查收，如有问题，请及时与数据中心联系，谢谢.",
    cc=["byron.wu@hstong.com", "murong.xie@hstong.com"],
    files=[
        "{{ var.value.email_data }}/ads_sa_email_attribution_user_data_{{ ds_nodash }}.zip"
    ],
    mime_charset='utf-8',
    dag=dag
)

mon_1_or_15 >> table_check_ads_sa_email_attribution_user_data >> ads_sa_email_attribution_user_data_excel >> ads_sa_email_attribution_user_data_zip >> send_ads_sa_email_attribution_user_data

# ======================================================================================================================
# 沙特-期权交易用户历史交易数据

table_check_ads_sa_email_client_option_trade_data_df = TableCheckOperator(
    task_id="table_check_ads_sa_email_client_option_trade_data_df",
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dwd_sa_mkt_member_invitation_df",
           "dws_sas_pub_user_first_data_df", "dws_sas_pty_user_info_df", "dws_sas_ast_client_asset_inf_di",
           "dws_sas_trd_client_asset_jour_inf_di", "dws_sas_ast_client_stock_inf_di"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_client_option_trade_data_df = BashOperator(
    task_id="ads_sa_email_client_option_trade_data_df",
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    bash_command=f" sh {ads_script_dir}/ads_sa_email_client_option_trade_data_df.sh" + " {{ ds }} " + curr_env
)

ads_sa_email_client_option_trade_data_df_excel = DataToExcelTransfer(
    task_id="ads_sa_email_client_option_trade_data_df_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/client_option_trade_data.sql",
    sheet_name='data',
    filepath="{{ var.value.email_data }}" + "/client_option_trade_data.xls",
    dag=dag
)

send_ads_sa_email_client_option_trade_data_df = EmailOperator(
    task_id="send_ads_sa_email_client_option_trade_data_df",
    to=email_config.get("send_ads_sa_email_client_option_trade_data_df"),
    subject="Sahm期权交易用户交易数据{{ ds_nodash }}",
    html_content="各位好，附件为Sahm期权交易用户历史交易数据，请查收，如有问题，请及时与数据中心联系，谢谢.",
    cc=["junpeng.quan@hstong.com", "murong.xie@hstong.com"],
    files=[
        "{{ var.value.email_data }}/client_option_trade_data_{{ ds_nodash }}.xls"
    ],
    mime_charset='utf-8',
    dag=dag
)

first_settle_status_week >> table_check_ads_sa_email_client_option_trade_data_df >> ads_sa_email_client_option_trade_data_df >> ads_sa_email_client_option_trade_data_df_excel >> send_ads_sa_email_client_option_trade_data_df

# =======================================================================================================================

# 8&18号报表客户(410168221-100705981)邮件

table_check_ads_bss_report_transaction_enquiry_di = TableCheckOperator(
    task_id="table_check_ads_bss_report_transaction_enquiry_di",
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_bss_report_transaction_enquiry_di"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_transaction_enquiry_excel = DataToExcelTransfer(
    task_id="ads_sa_email_transaction_enquiry_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_transaction_enquiry_excel.sql",
    sheet_name="data",
    filepath="{{ var.value.email_data }}" + "/transaction_enquiry.xls",
    dag=dag
)


send_ads_sa_email_transaction_enquiry_report = EmailOperator(
    task_id="send_ads_sa_email_transaction_enquiry_report",
    to=["no-reply@mscapital.sg","ricky.chan@vcglg.com"],
    # to=["lin.geng@hstong.com","murong.xie@hstong.com","chen.wang@hstong.com"],
    subject="Sahm - Client Report_Trading-{{ ds_nodash }}",
    html_content=f"""
    Hello, please check the Sahm - Client Report_Trading. If you have any questions, please contact us. Thank you.
    """,
    # cc=["lin.geng@hstong.com","murong.xie@hstong.com","chen.wang@hstong.com"],
    files=["{{ var.value.email_data }}/transaction_enquiry_{{ ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

check_pre_biz_status >> table_check_ads_bss_report_transaction_enquiry_di >> ads_sa_email_transaction_enquiry_excel >> send_ads_sa_email_transaction_enquiry_report

table_check_ads_bss_report_branch_holding_detail_pat_di = TableCheckOperator(
    task_id="table_check_ads_bss_report_branch_holding_detail_pat_di",
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_report_branch_holding_detail_pat_di"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)

ads_sa_email_branch_holding_detail_pat_excel = DataToExcelTransfer(
    task_id="ads_sa_email_branch_holding_detail_pat_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_branch_holding_detail_pat_excel.sql",
    sheet_name="data",
    filepath="{{ var.value.email_data }}" + "/branch_holding_detail_pat.xls",
    dag=dag
)


send_ads_sa_email_branch_holding_detail_pat_report = EmailOperator(
    task_id="send_ads_sa_email_branch_holding_detail_pat_report",
    to=["no-reply@mscapital.sg","ricky.chan@vcglg.com"],
    # to=["lin.geng@hstong.com","murong.xie@hstong.com","chen.wang@hstong.com"],
    subject="Sahm - Client Report_Holdings-{{ ds_nodash }}",
    html_content=f"""
    Hello, please check the Sahm - Client Report_Holdings. If you have any questions, please contact us. Thank you.
    """,
    # cc=["lin.geng@hstong.com","murong.xie@hstong.com","chen.wang@hstong.com"],
    files=["{{ var.value.email_data }}/branch_holding_detail_pat_{{ ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

check_pre_biz_status >> table_check_ads_bss_report_branch_holding_detail_pat_di >> ads_sa_email_branch_holding_detail_pat_excel >> send_ads_sa_email_branch_holding_detail_pat_report

# 沙特-206号报表数据

table_check_ads_sa_email_mutual_fund_investing_di = TableCheckOperator(
    task_id="table_check_ads_sa_email_mutual_fund_investing_di",
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_bss_report_mutual_fund_investing_di"],
    dag=dag,
    retries=20,
    retry_delay=timedelta(minutes=5)
)


ads_sa_email_mutual_fund_investing_di_excel = DataToExcelTransfer(
    task_id="ads_sa_email_mutual_fund_investing_di_excel",
    conn_id="hive_server_ro",
    conn_type="hive",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_mutual_fund_investing_di_excel.sql",
    sheet_name='data',
    filepath="{{ var.value.email_data }}" + "/sa_margin_contract_mutual_data.xls",
    dag=dag
)

send_ads_sa_email_mutual_fund_investing_di = EmailOperator(
    task_id="send_ads_sa_email_mutual_fund_investing_di",
    to=email_config.get("send_ads_sa_email_mutual_fund_investing_di"),
    subject="SA Margin Contract Mutual Data {{ ds_nodash }}",
    html_content="Dear all, the attachment contains the data for Report NO.206 (Murabaha Mutual Fund) (including free margin trading contracts). Please check it. If you have any questions, please contact the Data center promptly. Thank you very much.",
    cc=["junpeng.quan@hstong.com", "murong.xie@hstong.com"],
    files=[
        "{{ var.value.email_data }}/sa_margin_contract_mutual_data_{{ ds_nodash }}.xls"
    ],
    mime_charset='utf-8',
    dag=dag
)

daily >> table_check_ads_sa_email_mutual_fund_investing_di >> ads_sa_email_mutual_fund_investing_di_excel >> send_ads_sa_email_mutual_fund_investing_di


# ======================================================================================================================
# sahm出入金处理时效-10点任务

ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel_10 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel_10",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel.sql",
    sheet_name="用户入金状态处理记录",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_10.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel_10 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel_10",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel.sql",
    sheet_name="入金申请条数月",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_10.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel_10 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel_10",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel.sql",
    sheet_name="入金申请条数日",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_10.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel_10 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel_10",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel.sql",
    sheet_name="用户出资状态处理记录",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_10.xls",
    dag=dag
)

# ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel_10 = DataToExcelTransfer(
#     task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel_10",
#     conn_id="starrocks_ro_new",
#     conn_type="mysql",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel.sql",
#     sheet_name="出资驳回原因",
#     filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_10.xls",
#     dag=dag
# )

ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel_10 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel_10",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel.sql",
    sheet_name="出金申请条数月",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_10.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel_10 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel_10",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel.sql",
    sheet_name="出金申请条数日",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_10.xls",
    dag=dag
)

send_ads_sa_email_money_depoist_withdraw_timeliness_di_10 = EmailOperator(
    task_id="send_ads_sa_email_money_depoist_withdraw_timeliness_di_10",
    to=email_config.get("send_ads_sa_email_money_depoist_withdraw_timeliness_di"),
    # to=["murong.xie@hstong.com","lin.geng@hstong.com","chen.wang@hstong.com"],
    subject="Sahm出入金任务处理情况报表-{{ ds_nodash }}",
    html_content=f"""
    各位好，附件是 沙特出入金任务处理情况数据，请查收，如有问题，请及时与数据中心联系，谢谢。<br>
    """,
    # cc=["david.jw.qiao@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com"],
    files=["{{ var.value.email_data }}/sahm_money_depoist_withdraw_timeliness_data_10_{{ ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

(time_sensor_1800
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel_10 >> ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel_10
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel_10 >> ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel_10
 # >> ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel_10
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel_10
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel_10 >> send_ads_sa_email_money_depoist_withdraw_timeliness_di_10
)

# ======================================================================================================================

# ======================================================================================================================
# sahm出入金处理时效-16点任务

ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel_16 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel_16",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel.sql",
    sheet_name="用户入金状态处理记录",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_16.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel_16 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel_16",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel.sql",
    sheet_name="入金申请条数月",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_16.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel_16 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel_16",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel.sql",
    sheet_name="入金申请条数日",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_16.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel_16 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel_16",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel.sql",
    sheet_name="用户出资状态处理记录",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_16.xls",
    dag=dag
)

# ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel_16 = DataToExcelTransfer(
#     task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel_16",
#     conn_id="starrocks_ro_new",
#     conn_type="mysql",
#     ds="{{ ds_nodash }}",
#     sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel.sql",
#     sheet_name="出资驳回原因",
#     filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_16.xls",
#     dag=dag
# )

ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel_16 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel_16",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel.sql",
    sheet_name="出金申请条数月",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_16.xls",
    dag=dag
)

ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel_16 = DataToExcelTransfer(
    task_id="ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel_16",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ ds_nodash }}",
    sql="email/ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel.sql",
    sheet_name="出金申请条数日",
    filepath="{{ var.value.email_data }}" + "/sahm_money_depoist_withdraw_timeliness_data_16.xls",
    dag=dag
)

send_ads_sa_email_money_depoist_withdraw_timeliness_di_16 = EmailOperator(
    task_id="send_ads_sa_email_money_depoist_withdraw_timeliness_di_16",
    to=email_config.get("send_ads_sa_email_money_depoist_withdraw_timeliness_di"),
    # to=["murong.xie@hstong.com","lin.geng@hstong.com","chen.wang@hstong.com"],
    subject="Sahm出入金任务处理情况报表-{{ ds_nodash }}",
    html_content=f"""
    各位好，附件是 沙特出入金任务处理情况数据，请查收，如有问题，请及时与数据中心联系，谢谢。<br>
    """,
    # cc=["david.jw.qiao@hstong.com", "murong.xie@hstong.com", "junpeng.quan@hstong.com"],
    files=["{{ var.value.email_data }}/sahm_money_depoist_withdraw_timeliness_data_16_{{ ds_nodash }}.xls"],
    mime_charset='utf-8',
    dag=dag
)

(time_sensor_1100
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_01_excel_16 >> ads_sa_email_money_depoist_withdraw_timeliness_di_02_excel_16
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_03_excel_16 >> ads_sa_email_money_depoist_withdraw_timeliness_di_04_excel_16
 # >> ads_sa_email_money_depoist_withdraw_timeliness_di_05_excel_16
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_06_excel_16
 >> ads_sa_email_money_depoist_withdraw_timeliness_di_07_excel_16 >> send_ads_sa_email_money_depoist_withdraw_timeliness_di_16
 )

# ======================================================================================================================


# ======================================================================================================================
# 沙特-社区资讯覆盖度邮件

ads_sa_email_community_activity_data_excel = DataToExcelTransfer(
    task_id="ads_sa_email_community_activity_data_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ next_ds_nodash }}",
    sql="email/ads_sa_email_community_activity_data_excel.sql",
    sheet_name='汇总',
    filepath="{{ var.value.email_data }}" + "/community_activity_data.xls",
    dag=dag
)

ads_sa_email_community_activity_detail_excel = DataToExcelTransfer(
    task_id="ads_sa_email_community_activity_detail_excel",
    conn_id="starrocks_ro_new",
    conn_type="mysql",
    ds="{{ next_ds_nodash }}",
    sql="email/ads_sa_email_community_activity_detail_excel.sql",
    sheet_name='明细',
    filepath="{{ var.value.email_data }}" + "/community_activity_data.xls",
    dag=dag
)

send_ads_sa_email_community_activity_data = EmailOperator(
    task_id="send_ads_sa_email_community_activity_data",
    to=email_config.get("send_ads_sa_email_community_activity_data"),
    subject="社区活动数据",
    html_content="""数据如附件所示，辛苦查收。<br>
统计口径：圈选如下人数，在11-18到12-20期间 帖子评论数超过10条的帖子数和人数。<br>
1. 10-13到11-11 间没发帖但历史曾发过帖用户<br>
2. 10-13到11-11 间低发帖用户<br>
3. 11-11前已开户未发帖且10-13到11-11间有登录用户<br>""",
    cc=["lin.geng@hstong.com", "murong.xie@hstong.com"],
    files=[
        "{{ var.value.email_data }}/community_activity_data_{{ next_ds_nodash }}.xls"
    ],
    mime_charset='utf-8',
    dag=dag
)

time_sensor_0500 >> ads_sa_email_community_activity_data_excel >> ads_sa_email_community_activity_detail_excel >> send_ads_sa_email_community_activity_data

# ======================================================================================================================
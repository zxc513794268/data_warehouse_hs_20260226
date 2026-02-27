from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.exceptions import AirflowException
# from datahub_provider.lineage.datahub import DatahubLineageBackend
import random, time
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 50,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-SETTLE-BIT',
    default_args=default_args,
    schedule_interval="02 00 * * *",
    concurrency=4,
)

skip = DummyOperator(
    task_id='skip',
    dag=dag
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)
settle = DummyOperator(
    task_id='settle',
    dag=dag
)
fundSettle = DummyOperator(
    task_id='fundSettle',
    dag=dag
)


def checkSettleDayHK(**kwargs):
    today = kwargs.get('ds_nodash')
    sqls = '''SELECT trade_day_bit&1 from orionbroker.muster_trade_date_plan where present_date='{ds}' '''.format(
        ds=today)
    print(sqls)
    with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
        cursor.execute(sqls)
        result = cursor.fetchall()
        if int(result[0][0]) == 1:
            print("%s 为港股清算日" % (today))
            return 'checkSettleBitHK'
        else:
            print("%s 不为港股清算日，跳过" % (today))
            return 'end'


def checkSettleDayUS(**kwargs):
    today = kwargs.get('ds_nodash')
    sqls = '''SELECT trade_day_bit&2 from orionbroker.muster_trade_date_plan where present_date='{ds}' '''.format(
        ds=today)
    print(sqls)
    with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
        cursor.execute(sqls)
        result = cursor.fetchall()
        if int(result[0][0]) == 2:
            print("%s 为美股清算日" % (today))
            return 'checkSettleBitUS'
        else:
            print("%s 不为交易日，跳过" % (today))
            return 'end'


def checkSettleBitHK(**kwargs):
    nodash = kwargs.get('ds_nodash')
    print("开始检查港股是否清算完成:%s" % nodash)
    message = []
    for i in range(0, 10):
        message = []
        with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
            cursor.execute(
                "SELECT settled_bit&1 from orionbroker.muster_trade_date_plan where present_date='%s'" % nodash)
            result = cursor.fetchall()
        result = result[0] if result else [1]
        if result[0] != 1:
            message.append("港股市场未清算完-%s" % (result[0]))
        if not message:
            print("港股清算完成-%s" % (result[0]))
            break
        print(",".join(message))
        time.sleep(60)
    if message:
        raise AirflowException(",".join(message))


def checkSettleBitUS(**kwargs):
    nodash = kwargs.get('ds_nodash')
    print("开始检查美股是否清算完成:%s" % nodash)
    message = []
    for i in range(0, 40):
        message = []
        with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
            cursor.execute(
                f""" SELECT  settled_bit&2 from orionbroker.muster_trade_date_plan where present_date in (SELECT date_format(cast(json_extract(json_extract(features,"$.marketTradeDate"),"$[0].tradeDate") as CHAR) ,"%Y-%m-%d")  from orionbroker.balance_log_date_plan where balance_log_date ='{nodash}') """)
            result = cursor.fetchall()
        result = result[0] if result else [1]
        if result[0] != 2:
            message.append("美股市场未清算完-%s" % (result[0]))
        if not message:
            print("美股清算完成-%s" % (result[0]))
            break
        print(",".join(message))
        time.sleep(60 * 5)
    if message:
        raise AirflowException(",".join(message))


def checkSettleDay(**kwargs):
    today = kwargs.get('ds_nodash')
    #    sqls = '''SELECT IF(sa_trade_status = 1 OR us_trade_status = 1, 1, 0) AS biz_day_flag
    #     , present_date
    #     , us_trade_status
    #     , sa_trade_status
    #     , system_bit
    #     , trade_day_bit
    #     , trade_half_bit
    #FROM (SELECT present_date
    #           , IF(system_bit & 2 = 2 AND (trade_day_bit & 2 = 2 OR trade_half_bit & 2 = 2), 1, 0)       AS us_trade_status
    #           , IF(system_bit & 64 = 64 AND (trade_day_bit & 64 = 64 OR trade_half_bit & 64 = 64), 1, 0) AS sa_trade_status
    #           , system_bit
    #           , trade_day_bit
    #           , trade_half_bit
    #      FROM orionbroker.muster_trade_date_plan
    #      WHERE present_date = '{ds}') t'''.format(
    #        ds=today)

    sqls = '''
        select if(sum(if(trading_day_type in (1,2) or settlement_day_type in (3),1,0))>0,1,0) as settle_day_flag from orionbroker.trading_calendar_date where natural_date='{ds}' and trading_calendar_type in (1,2) group by natural_date
    '''.format(ds=today)


    print(sqls)
    with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
        cursor.execute(sqls)
        result = cursor.fetchall()
        print(f'result:{result}')
        if int(result[0][0]) > 0:
            print("%s 为营业日" % (today))
            return 'settle'
        else:
            print("%s 不为营业日，跳过" % (today))
            return 'end'
def checkFundSettletDay(**kwargs):
    today = kwargs.get('ds')
    sqls = '''SELECT status from hs_fund_ows.fund_calendar where category_id = 0 and trade_date='{ds}' '''.format(
        ds=today)
    print(sqls)
    retry_count = 0
    MAX_RETRY=0
    RETRY_INTERVAL=5 # 5 minutes
    if curr_env == 'feature' or curr_env == 'uat':
        MAX_RETRY=12
    else:
        MAX_RETRY=12
    with MySqlHook(mysql_conn_id='hs_fund_ows_ro').get_cursor() as cursor:
        # 当前测试环境无人维护基金清算，故此走特殊处理避免影响证券正常清算数据！！！
        while retry_count < MAX_RETRY:
            cursor.execute(sqls)
            result = cursor.fetchall()
            print(f'result:{result}')
            if result and result[0][0] is not None:
                if int(result[0][0]) > 0:
                    print("%s 为基金清算日" % (today))
                    return 'fundSettle'
                else:
                    print("%s 不为基金清算日，跳过" % (today))
                    return 'end'
            else:
                retry_count += 1
                print(f"第 {retry_count} 次查询, result is None. Retrying in {RETRY_INTERVAL} minutes...")
                time.sleep(RETRY_INTERVAL * 60)  # 等待 5 分钟

        # 多次查询后仍然没有获得结果
        if curr_env == 'feature' or curr_env == 'uat' or curr_env == 'prod':
            print("环境 %s 在%s 日期业务不做基金清算,默认为非清算日,跳过" % (curr_env, today))
            return 'end'
    # with MySqlHook(mysql_conn_id='hs_fund_ows_ro').get_cursor() as cursor:
    #     cursor.execute(sqls)
    #     result = cursor.fetchall()
    #     print(f'result:{result}')
    #     if result and result[0][0] is not None:
    #         if int(result[0][0]) > 0:
    #             print("%s 为基金清算日" % (today))
    #             return 'fundSettle'
    #         else:
    #             print("%s 不为基金清算日，跳过" % (today))
    #             return 'end'
    #     if curr_env=='feature' or curr_env=='uat':
    #         print("环境 %s 在%s 日期业务不做基金清算,默认为非清算日,跳过" % (curr_env,today))
    #         return 'end'


def checkSettleBitSA(**kwargs):
    nodash = kwargs.get('ds_nodash')
    print("开始检查营业日是否日切完成:%s" % nodash)
    import datetime
    message = []
    for i in range(0, 40):
        message = []
        with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
            cursor.execute("SELECT status from orionbroker.balance_log_date_plan where balance_log_date='%s' " % nodash)
            result = cursor.fetchall()
        result = result[0] if result else [1]
        if result[0] != 9:
            message.append("营业日未日切完成-%s" % (result[0]))
            current_time = datetime.datetime.now()
            if current_time.hour >= 18 and i % 2 == 0:
                body = (
                    f"""{{"AlarmType":"WARN","AlarmMsg":"Region[SAHM],当前时间：{current_time},营业日还未日切完成[{nodash}],请及时关注!"}}""")
                # dingbot_msg('WARN',body)
        if not message:
            print("营业日日切完成-%s" % (result[0]))
            current_time = datetime.datetime.now()
            body = (
                f"""{{"AlarmType":"INFO","AlarmMsg":"Region[SAHM],营业日日切完成[{nodash}],发生时间：{current_time}"}}""")
            # dingbot_msg('INFO',body)
            break
        print(",".join(message))
        time.sleep(60 * 5)
    if message:
        raise AirflowException(",".join(message))

def checkFundSettle(**kwargs):
    ds = kwargs.get('ds')
    print("开始检查营业日基金是否日切完成:%s" % ds)
    import datetime
    message = []
    MAX_TRY = 40
    for i in range(0, MAX_TRY):
        message = []
        with MySqlHook(mysql_conn_id='hs_fund_ows_ro').get_cursor() as cursor:
            cursor.execute("SELECT settle_flag from hs_fund_ows.fund_calendar where category_id = 0 and trade_date='%s' " % ds)
            result = cursor.fetchall()
        result = result[0] if result else [1]
        if result[0] != 1:
            if i<(MAX_TRY-1):
                message.append("营业日基金未日切完成-%s" % (result[0]))
                current_time = datetime.datetime.now()
                if current_time.hour >= 18 and i % 2 == 0:
                    body = (
                        f"""{{"AlarmType":"WARN","AlarmMsg":"Region[SAHM],当前时间：{current_time},营业日基金还未日切完成[{ds}],请及时关注!"}}""")
                    # dingbot_msg('WARN',body)
            else:
                if curr_env in ('feature','uat'):
                    print("测试环境基金查询过久未完成清算，默认营业日基金日切完成-1")
                    current_time = datetime.datetime.now()
                    body = (
                        f"""{{"AlarmType":"INFO","AlarmMsg":"Region[SAHM],营业日基金日切完成[{ds}],发生时间：{current_time}"}}""")
                else:
                    message.append("营业日基金未日切完成-%s" % (result[0]))
                    current_time = datetime.datetime.now()
                    if current_time.hour >= 18 and i % 2 == 0:
                        body = (
                            f"""{{"AlarmType":"WARN","AlarmMsg":"Region[SAHM],当前时间：{current_time},营业日基金还未日切完成[{ds}],请及时关注!"}}""")
        if not message:
            print("营业日基金日切完成-%s" % (result[0]))
            current_time = datetime.datetime.now()
            body = (
                f"""{{"AlarmType":"INFO","AlarmMsg":"Region[SAHM],营业日基金日切完成[{ds}],发生时间：{current_time}"}}""")
            # dingbot_msg('INFO',body)
            break
        print(",".join(message))
        time.sleep(60 * 5)
    if message:
        raise AirflowException(",".join(message))

#
# checkSettleDayHK = BranchPythonOperator(
#     task_id='checkSettleDayHK',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleDayHK
# )
#
# checkSettleDayUS = BranchPythonOperator(
#     task_id='checkSettleDayUS',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleDayUS
# )

checkSettleDay = BranchPythonOperator(
    task_id='checkSettleDay',
    dag=dag,
    provide_context=True,
    python_callable=checkSettleDay
)

checkFundSettletDay = BranchPythonOperator(
    task_id='checkFundSettletDay',
    dag=dag,
    provide_context=True,
    python_callable=checkFundSettletDay
)
#
# checkClearHK = PythonOperator(
#     task_id='checkSettleBitHK',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleBitHK
#  )
#
# checkClearUS = PythonOperator(
#     task_id='checkSettleBitUS',
#     dag=dag,
#     provide_context=True,
#     python_callable=checkSettleBitUS
#  )

checkClearSA = PythonOperator(
    task_id='checkSettleBitSA',
    dag=dag,
    provide_context=True,
    python_callable=checkSettleBitSA,
)
checkClearFund = PythonOperator(
    task_id='checkFundSettle',
    dag=dag,
    provide_context=True,
    python_callable=checkFundSettle,
)

start >> checkSettleDay
start >> checkFundSettletDay
checkSettleDay >> settle
checkSettleDay >> skip
checkFundSettletDay >> fundSettle
checkFundSettletDay >> skip

# settle >> checkSettleDayHK
# checkSettleDayHK >> end
# checkSettleDayHK  >> checkClearHK

#
# settle >> checkSettleDayUS
# checkSettleDayUS  >>  end
# checkSettleDayUS  >>  checkClearUS

settle >> checkClearSA >> end
fundSettle >> checkClearFund >> end

if __name__ == '__main__':
    dag.cli()

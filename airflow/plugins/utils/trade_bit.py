from airflow.hooks.mysql_hook import MySqlHook


# 检查清算日期及清算状态
def checkSettleDayUST0(**kwargs):
    next_nodash = kwargs.get('next_ds_nodash')
    #sqls = '''SELECT settle_day_bit&2 from orionbroker.muster_trade_date_plan where present_date='{next_nodash}' '''.format(
    #    next_nodash=next_nodash)

    sqls = '''SELECT if(settlement_day_type=3,2,0) from orionbroker.trading_calendar_date where natural_date='{next_nodash}' and trading_calendar_type in (2) '''.format(
        next_nodash=next_nodash)
    print(sqls)
    with MySqlHook(mysql_conn_id='orionbroker_ro').get_cursor() as cursor:
        cursor.execute(sqls)
        result = cursor.fetchall()
        print(f'result:{result}')
        if int(result[0][0]) == 2:
            print("%s 为美股清算日" % (next_nodash))
            return 'settle'
        else:
            print("%s 不为清算日，跳过" % (next_nodash))
            return 'end'
